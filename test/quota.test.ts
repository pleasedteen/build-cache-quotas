import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { isOutOfSpace, openCache, OutOfSpaceError } from '../src/index.js';
import { cleanup, deriveArtifact, KiB, makeClock, makeTempDir } from './util.js';

const A = 128 * KiB; // artifact size used throughout
const CONFIG = {
  totalBudget: 1152 * KiB,
  guarantees: { mainline: 576 * KiB, regression: 576 * KiB },
};

async function setup(t: test.TestContext) {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const mainline = await openCache({ dir, group: 'mainline', config: CONFIG, now: clock.now });
  const regression = await openCache({ dir, group: 'regression', now: clock.now });
  t.after(async () => {
    await mainline.close();
    await regression.close();
  });
  return { mainline, regression, clock };
}

async function publishRange(
  cache: Awaited<ReturnType<typeof openCache>>,
  prefix: string,
  count: number,
  clock: { tick: (ms?: number) => void },
): Promise<void> {
  for (let i = 1; i <= count; i++) {
    await cache.put(`${prefix}${i}`, deriveArtifact(`${prefix}${i}`, A));
    clock.tick();
  }
}

test('idle space is borrowable; guaranteed write reclaims the other group\'s borrowed entries, coldest first, skipping leased ones', async (t) => {
  const { mainline, regression, clock } = await setup(t);

  await publishRange(mainline, 'm', 3, clock); // 384 KiB, mainline idles 192 KiB of its guarantee
  await publishRange(regression, 'r', 6, clock); // 768 KiB -> borrows 192 KiB: r1, r2 are borrowed

  let stats = await regression.stats();
  assert.equal(stats.groups['regression']!.publishedBytes, 6 * A);
  assert.equal(stats.groups['regression']!.borrowedBytes, 2 * A);
  assert.equal(stats.freeBytes, 0);

  // Pin r1 (the coldest borrowed entry) with a read lease.
  const held = await regression.get('r1');
  assert.ok(held);

  // mainline's write is covered by its guarantee (384+128 <= 576), so it
  // may reclaim regression's borrowed entries: r1 is leased and skipped,
  // r2 is reclaimed.
  await mainline.put('m4', deriveArtifact('m4', A));
  assert.equal(await regression.has('r2'), false, 'coldest reclaimable borrowed entry evicted');
  assert.equal(await regression.has('r1'), true, 'leased entry survives');
  assert.equal(await mainline.has('m1'), true, 'own entries untouched while borrowing back');

  // The held read is a verified hit and is not disturbed by eviction.
  assert.ok((await held.read()).equals(deriveArtifact('r1', A)));
  await held.release();

  stats = await mainline.stats();
  assert.equal(stats.groups['mainline']!.publishedBytes, 4 * A);
  assert.equal(stats.groups['regression']!.publishedBytes, 5 * A);
});

test('a write beyond the guarantee reclaims only its own group', async (t) => {
  const { mainline, regression, clock } = await setup(t);

  await publishRange(mainline, 'm', 4, clock); // 512 KiB
  await publishRange(regression, 'r', 5, clock); // 640 KiB, borrowed r1

  // 512 + 128 = 640 > 576: not covered by the guarantee -> own group only.
  await mainline.put('m5', deriveArtifact('m5', A));
  assert.equal(await mainline.has('m1'), false, 'own coldest entry reclaimed');
  assert.equal(await regression.has('r1'), true, 'other group untouched by non-guaranteed write');
  assert.equal(await regression.has('r5'), true);
});

test('out of space is identifiable and reclaims nothing on failure', async (t) => {
  const { mainline, regression, clock } = await setup(t);

  await publishRange(mainline, 'm', 4, clock); // 512 KiB
  await publishRange(regression, 'r', 5, clock); // 640 KiB; budget full

  const err = await regression
    .put('huge', deriveArtifact('huge', 900 * KiB))
    .then(() => null)
    .catch((e: unknown) => e);
  assert.ok(err instanceof OutOfSpaceError, 'typed error');
  assert.ok(isOutOfSpace(err), 'identifiable via isOutOfSpace');
  assert.equal((err as OutOfSpaceError).code, 'E_CACHE_NOSPC', 'identifiable via code');

  // Nothing was reclaimed by the failed attempt.
  for (const k of ['r1', 'r2', 'r3', 'r4', 'r5']) {
    assert.equal(await regression.has(k), true, `${k} still present`);
  }
  for (const k of ['m1', 'm2', 'm3', 'm4']) {
    assert.equal(await mainline.has(k), true, `${k} still present`);
  }
});

test('new publish counts as a successful access (LRU order)', async (t) => {
  const { mainline, regression, clock } = await setup(t);

  await publishRange(mainline, 'm', 4, clock); // m1..m4
  await publishRange(regression, 'r', 5, clock); // budget now full

  // Re-publish m1 (idempotent hit) -> m1 becomes the hottest entry.
  await mainline.put('m1', deriveArtifact('m1', A));
  clock.tick();

  await mainline.put('m5', deriveArtifact('m5', A)); // not guaranteed -> evicts own coldest
  assert.equal(await mainline.has('m1'), true, 'recently re-published entry kept');
  assert.equal(await mainline.has('m2'), false, 'm2 was the coldest instead');
});

test('verified reads count as successful accesses', async (t) => {
  const { mainline, regression, clock } = await setup(t);

  await publishRange(mainline, 'm', 4, clock);
  await publishRange(regression, 'r', 5, clock);

  // Verified read of m1 makes it the hottest entry.
  assert.ok(await mainline.getBuffer('m1'));
  clock.tick();

  await mainline.put('m5', deriveArtifact('m5', A));
  assert.equal(await mainline.has('m1'), true, 'recently read entry kept');
  assert.equal(await mainline.has('m2'), false);
});

test('staging bytes of in-flight writes count toward the budget', async (t) => {
  const { mainline, regression, clock } = await setup(t);

  await publishRange(mainline, 'm', 4, clock); // 512
  await publishRange(regression, 'r', 4, clock); // 512; free = 128 KiB

  // A slow regression write of 128 KiB reserves the remaining space.
  const chunks = [deriveArtifact('w1a', 64 * KiB), deriveArtifact('w1b', 64 * KiB)];
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => (openGate = resolve));
  const stream = Readable.from(
    (async function* () {
      yield chunks[0]!;
      await gate; // paused mid-transmission
      yield chunks[1]!;
    })(),
  );
  const putPromise = regression.put('w1', stream, { size: 128 * KiB });

  // Wait until the write is admitted and its reservation is visible.
  let stats = await mainline.stats();
  for (let i = 0; i < 100 && stats.groups['regression']!.stagingBytes === 0; i++) {
    await new Promise((r) => setTimeout(r, 5));
    stats = await mainline.stats();
  }
  assert.equal(stats.groups['regression']!.stagingBytes, 128 * KiB);
  assert.equal(stats.freeBytes, 0, 'reservation consumes the remaining budget');

  openGate();
  await putPromise;
  assert.equal(await regression.has('w1'), true);
  assert.equal((await mainline.stats()).groups['regression']!.stagingBytes, 0);
});
