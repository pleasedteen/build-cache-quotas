import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import { openCache } from '../src/index.js';
import { cleanup, deriveArtifact, KiB, makeClock, makeTempDir } from './util.js';

const CONFIG = { totalBudget: 256 * KiB, guarantees: { g: 256 * KiB } };

test('an active read lease protects the entry from reclamation', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const cache = await openCache({ dir, group: 'g', config: CONFIG, now: clock.now });
  t.after(() => cache.close());

  await cache.put('a1', deriveArtifact('a1', 64 * KiB));
  clock.tick();
  await cache.put('a2', deriveArtifact('a2', 64 * KiB));
  clock.tick();

  const held = await cache.get('a1');
  assert.ok(held);

  // 128 KiB free, write 192 KiB: must reclaim 64 KiB. a1 is leased -> a2 goes.
  await cache.put('a3', deriveArtifact('a3', 192 * KiB));
  assert.equal(await cache.has('a1'), true, 'leased entry survives');
  assert.equal(await cache.has('a2'), false, 'unleased coldest entry reclaimed');

  // After release the entry becomes reclaimable again.
  await held.release();
  await cache.put('a4', deriveArtifact('a4', 64 * KiB));
  assert.equal(await cache.has('a1'), false, 'released entry reclaimed');
  assert.equal(await cache.has('a3'), true);
});

test('leased payload path stays readable while reclamation happens', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'g', config: CONFIG });
  t.after(() => cache.close());

  const payload = deriveArtifact('pinned', 64 * KiB);
  await cache.put('pinned', payload);
  await cache.put('filler', deriveArtifact('filler', 192 * KiB));

  const held = await cache.get('pinned');
  assert.ok(held);
  // Force reclamation of everything reclaimable.
  await cache.put('big', deriveArtifact('big', 192 * KiB));
  // The leased file is still there and verifies.
  await held.verify();
  const buf = await held.read();
  assert.ok(buf.equals(payload));
  await held.release();
});

test('a write is invisible to other processes until it commits', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const writer = await openCache({ dir, group: 'g', config: CONFIG });
  const reader = await openCache({ dir, group: 'g' });
  t.after(async () => {
    await writer.close();
    await reader.close();
  });

  const chunks = [deriveArtifact('c1', 16 * KiB), deriveArtifact('c2', 16 * KiB)];
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => (openGate = resolve));
  const stream = Readable.from(
    (async function* () {
      yield chunks[0]!;
      await gate; // paused mid-transmission
      yield chunks[1]!;
    })(),
  );
  const putPromise = writer.put('k', stream, { size: 32 * KiB });

  // Give the writer a moment to start transmitting.
  await new Promise((r) => setTimeout(r, 50));

  // While the write is in flight the key is invisible...
  assert.equal(await reader.get('k'), null);
  assert.equal(await reader.has('k'), false);

  // ...and other processes can still read and complete writes.
  await writer.put('other', deriveArtifact('other', 8 * KiB));
  assert.ok(await reader.getBuffer('other'));

  openGate();
  await putPromise;

  // After commit the entry becomes visible.
  assert.ok(await reader.getBuffer('k'));
});
