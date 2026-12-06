import assert from 'node:assert/strict';
import { fork, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { openCache } from '../src/index.js';
import { content as helperContent } from '../testhelpers/crash-writer.js';
import { cleanup, deriveArtifact, KiB, makeTempDir } from './util.js';

const HELPER = fileURLToPath(new URL('../testhelpers/crash-writer.js', import.meta.url));
const CONFIG = { totalBudget: 256 * KiB, guarantees: { g: 256 * KiB } };
const ROOMY = { totalBudget: 512 * KiB, guarantees: { g: 512 * KiB } };
const A = 64 * KiB;

async function waitFor(cond: () => Promise<boolean>, timeoutMs = 8000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await cond()) return;
    if (Date.now() > deadline) throw new Error('condition not met before timeout');
    await new Promise((r) => setTimeout(r, 10));
  }
}

function spawnHelper(args: string[]): {
  child: ChildProcess;
  waitFor: (marker: string) => Promise<void>;
} {
  const child = fork(HELPER, args, { stdio: ['ignore', 'pipe', 'inherit', 'ipc'] });
  let output = '';
  const waiters: { marker: string; resolve: () => void }[] = [];
  child.stdout!.on('data', (chunk: Buffer) => {
    output += chunk.toString();
    for (const w of [...waiters]) {
      if (output.includes(w.marker)) {
        waiters.splice(waiters.indexOf(w), 1);
        w.resolve();
      }
    }
  });
  return {
    child,
    waitFor: (marker: string) =>
      new Promise<void>((resolve, reject) => {
        if (output.includes(marker)) return resolve();
        waiters.push({ marker, resolve });
        child.on('exit', (code) => {
          if (!output.includes(marker)) {
            reject(new Error(`helper exited (${code}) before "${marker}"; output: ${output}`));
          }
        });
      }),
  };
}

function kill(child: ChildProcess): Promise<void> {
  return new Promise((resolve) => {
    child.once('exit', () => resolve());
    child.kill('SIGKILL');
  });
}

test('failed physical delete keeps the entry offline and billed in trash, never as a dangling index', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  // Seed four entries: budget full at 256 KiB.
  const seed = await openCache({ dir, group: 'g', config: CONFIG });
  const payloads = new Map<string, Buffer>();
  for (const k of ['a', 'b', 'c', 'd']) {
    const p = deriveArtifact(k, A);
    payloads.set(k, p);
    await seed.put(k, p);
  }
  await seed.close();

  // A writer whose trash unlinks always fail. The write needs 64 KiB, so
  // the coldest entry ("a") is reclaimed and its payload gets stuck in trash.
  const faulty = spawnHelper(['faultput', dir, 'g', 'e', String(A), 'trash-unlink-fail']);
  await faulty.waitFor('COMMITTED');
  await new Promise((r) => faulty.child.once('exit', r));

  // Observe the state while deletes still fail: this opener inherits the
  // same fault so the stuck trash stays on disk.
  const check = await openCache({
    dir,
    group: 'g',
    faults: {
      unlinkTrash: () => {
        const err = new Error('injected') as NodeJS.ErrnoException;
        err.code = 'EIO';
        return Promise.reject(err);
      },
    },
  });
  t.after(() => check.close());

  // The victim is fully offline: no phantom index entry.
  assert.equal(await check.has('a'), false, 'reclaimed entry is offline, not a dangling index');
  assert.equal(await check.get('a'), null);
  assert.equal(await check.getBuffer('a'), null);

  // The new entry is queryable, readable and billed as published.
  assert.equal(await check.has('e'), true);
  assert.ok((await check.getBuffer('e'))!.equals(helperContent('e', A)));

  // Unrelated entries survive untouched and still verify.
  for (const k of ['b', 'c', 'd']) {
    assert.ok((await check.getBuffer(k))!.equals(payloads.get(k)!));
  }

  // The stuck trash payload still occupies its bytes. Four live entries
  // (256 KiB) plus one undeleted trash payload (64 KiB) exceed the budget
  // until the delete succeeds: the bytes are reported honestly rather
  // than silently freed.
  let stats = await check.stats();
  assert.equal(stats.trashBytes, A, 'residual trash copy still counts toward the budget');
  assert.equal(stats.usedBytes, CONFIG.totalBudget + A);
  assert.equal(stats.freeBytes, -A, 'no phantom free space from an undeleted payload');
  assert.equal(stats.groups['g']!.stagingBytes, 0, 'committed write holds no staging reservation');

  // Pin every remaining live entry with a read lease so nothing is
  // reclaimable. With trash still locking 64 KiB and no entry left to
  // evict, the next write must report NOSPC and reclaim nothing.
  const leases = [];
  for (const k of ['b', 'c', 'd', 'e']) {
    const art = await check.get(k);
    assert.ok(art, `lease on ${k}`);
    leases.push(art!);
  }
  const trashBefore = (await check.stats()).trashBytes;
  const err = await check
    .put('f', deriveArtifact('f', A))
    .then(() => null)
    .catch((e: unknown) => e);
  assert.ok(err && (err as { code?: string }).code === 'E_CACHE_NOSPC', 'NOSPC under stuck trash');
  for (const k of ['b', 'c', 'd', 'e']) assert.equal(await check.has(k), true, 'nothing reclaimed');
  assert.equal((await check.stats()).trashBytes, trashBefore, 'failed write adds no trash');
  for (const art of leases) await art.release();

  // Once the fault disappears (a normal opener), recovery finishes the
  // delete. Four live entries (b,c,d,e) still fill the budget, so free is
  // 0 — but the stuck-trash overage (negative free) is gone and the cache
  // is healthy again.
  await check.close();
  const recovered = await openCache({ dir, group: 'g' });
  t.after(() => recovered.close());
  const after = await recovered.stats();
  assert.equal(after.trashBytes, 0, 'trash emptied on reopen');
  assert.equal(after.freeBytes, 0, 'back to an honest full budget');
  assert.equal(after.usedBytes, CONFIG.totalBudget);
  // Evicting one live entry now works normally and admits a new write
  // with no trash left behind.
  const beforeCount = (await recovered.stats()).groups['g']!.publishedCount;
  await recovered.put('g', deriveArtifact('g', A));
  assert.ok(await recovered.getBuffer('g'));
  const finalStats = await recovered.stats();
  assert.equal(finalStats.trashBytes, 0, 'healthy reclamation leaves no trash');
  assert.equal(finalStats.groups['g']!.publishedCount, beforeCount, 'one entry replaced, count stable');
  assert.equal(finalStats.usedBytes, CONFIG.totalBudget);
});

test('a stuck physical delete does not block reads or writes using unreserved free space', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  // Model storage that is stuck for the first attempts and then recovers:
  // the unlink hook blocks while `storageDown` is true and succeeds once
  // the test flips it. The reaper keeps retrying detached, so neither the
  // evicting write nor any other process waits on the stuck delete.
  let storageDown = true;
  t.after(() => {
    storageDown = false;
  });
  const stuckCache = await openCache({
    dir,
    group: 'g',
    config: ROOMY,
    faults: {
      unlinkTrash: async (trashPath: string) => {
        while (storageDown) {
          await new Promise((r) => setTimeout(r, 15));
        }
        // Storage recovered: perform the real delete.
        await fs.promises.unlink(trashPath).catch(() => {});
      },
    },
  });
  t.after(() => stuckCache.close().catch(() => {}));

  // 64 KiB published, 448 KiB free.
  await stuckCache.put('seed', deriveArtifact('seed', A));

  const other = await openCache({ dir, group: 'g' });
  t.after(() => other.close());

  // Fill the whole 512 KiB budget (8 entries total).
  for (let i = 2; i <= 8; i++) {
    await stuckCache.put(`x${i}`, deriveArtifact(`x${i}`, A));
  }

  // This write must evict the coldest entry ("seed"): the metadata
  // transition and the admission complete immediately; only the detached
  // physical unlink is stuck.
  const evicting = stuckCache.put('x9', deriveArtifact('x9', A));
  await evicting;
  assert.equal(await stuckCache.has('seed'), false, 'victim is offline despite the stuck delete');

  // Meanwhile the other process reads and writes normally. None of these
  // need reclamation, so they never wait on the stuck unlink.
  assert.ok((await other.getBuffer('x9'))!.equals(deriveArtifact('x9', A)));
  // 64 KiB is currently locked in trash; nothing fits until the gate
  // opens, but reads are entirely unaffected.
  assert.ok((await other.getBuffer('x8'))!.equals(deriveArtifact('x8', A)));

  // The stuck payload still honestly consumes its bytes while undeleted:
  // 8 live entries (512 KiB) plus 1 stuck trash (64 KiB) is reported as
  // negative free space, never silently forgiven.
  let stats = await other.stats();
  assert.equal(stats.trashBytes, A, 'residual copy keeps billing until really unlinked');
  assert.equal(stats.usedBytes, ROOMY.totalBudget + A);
  assert.equal(stats.freeBytes, -A);
  assert.equal(stats.groups['g']!.publishedBytes, ROOMY.totalBudget);

  // Once the storage recovers, the reaper's retries finish the pending
  // delete and the bytes return without any process reopening.
  storageDown = false;
  await waitFor(async () => (await other.stats()).trashBytes === 0);
  stats = await other.stats();
  assert.equal(stats.trashBytes, 0);
  assert.equal(stats.groups['g']!.stagingBytes, 0);

  // And a write using the newly freed space now succeeds.
  await other.put('after', deriveArtifact('after', 32 * KiB));
  assert.ok(await stuckCache.getBuffer('after'));
});

test('SIGKILL between the trash rename and the index unlink converges to one offline entry', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  const seed = await openCache({ dir, group: 'g', config: CONFIG });
  const keepPayload = deriveArtifact('keep', A);
  await seed.put('victim', deriveArtifact('victim', A));
  await seed.put('k2', deriveArtifact('k2', A));
  await seed.put('k3', deriveArtifact('k3', A));
  await seed.put('keep', keepPayload);
  await seed.close();

  // The child is hard-killed right after moving "victim" into trash.
  const child = spawnHelper(['faultput', dir, 'g', 'new', String(A), 'trash-rename-kill']);
  await child.waitFor('TRASHED');
  await kill(child.child);

  const recovered = await openCache({ dir, group: 'g' });
  t.after(() => recovered.close());

  // Victim fully offline (no dangling index), new write never visible...
  assert.equal(await recovered.has('victim'), false);
  assert.equal(await recovered.getBuffer('victim'), null);
  assert.equal(await recovered.has('new'), false);
  // ...everything else intact and readable.
  assert.ok((await recovered.getBuffer('keep'))!.equals(keepPayload));
  assert.ok(await recovered.getBuffer('k2'));
  assert.ok(await recovered.getBuffer('k3'));

  const stats = await recovered.stats();
  assert.equal(stats.trashBytes, 0, 'recovery finished the pending delete');
  assert.equal(stats.groups['g']!.stagingBytes, 0, 'killed write holds no reservation');
  assert.equal(stats.freeBytes, A, 'the reclaimed 64 KiB is available again');

  // The freed space is immediately reusable.
  await recovered.put('again', deriveArtifact('again', A));
  assert.ok(await recovered.getBuffer('again'));
});

test('a failed write releases its reservation even when the staging unlink fails', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  const cache = await openCache({
    dir,
    group: 'g',
    config: CONFIG,
    faults: {
      unlinkStaging: () => {
        const err = new Error('injected') as NodeJS.ErrnoException;
        err.code = 'EIO';
        return Promise.reject(err);
      },
    },
  });
  t.after(() => cache.close());
  await cache.put('seed', deriveArtifact('seed', A));

  // A stream that errors mid-transmission: the write fails and aborts.
  const stream = Readable.from(
    (async function* () {
      yield deriveArtifact('broken-part1', A / 2);
      throw new Error('injected stream failure');
    })(),
  );
  await assert.rejects(() => cache.put('broken', stream, { size: A }));

  assert.equal(await cache.has('broken'), false, 'failed write published nothing');

  // The reservation is gone: a full-budget-sized write is admitted based
  // on real usage, not phantom staging bytes.
  const stats = await cache.stats();
  assert.equal(stats.groups['g']!.stagingBytes, 0, 'failed write does not hold quota');
  assert.equal(stats.freeBytes, CONFIG.totalBudget - A);

  await cache.put('replacement', deriveArtifact('replacement', 128 * KiB));
  assert.ok(await cache.getBuffer('replacement'));
});

test('reopening repeatedly only reconciles unfinished operations and never disturbs intact entries', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  const first = await openCache({ dir, group: 'g', config: CONFIG });
  const survivor = deriveArtifact('survivor', A);
  const victimPayload = deriveArtifact('victim', A);
  await first.put('victim', victimPayload);
  await first.put('survivor', survivor);
  await first.close();

  // Inject a half-finished reclaim on disk: journal + payload in trash,
  // index entry still present (the exact SIGKILL window).
  const victimIndex = fs
    .readdirSync(path.join(dir, 'index'))
    .map((n) => path.join(dir, 'index', n))
    .find((p) => JSON.parse(fs.readFileSync(p, 'utf8')).key === 'victim')!;
  const hash = path.basename(victimIndex, '.json');
  const reclaimId = `manual-${Date.now()}`;
  fs.mkdirSync(path.join(dir, 'reclaims'), { recursive: true });
  fs.renameSync(path.join(dir, 'objects', hash), path.join(dir, 'trash', reclaimId));
  fs.writeFileSync(
    path.join(dir, 'reclaims', `${reclaimId}.json`),
    JSON.stringify({
      reclaimId,
      keyHash: hash,
      objectPath: path.join(dir, 'objects', hash),
      trashPath: path.join(dir, 'trash', reclaimId),
      createdAt: Date.now(),
    }),
  );

  for (let i = 0; i < 3; i++) {
    const c = await openCache({ dir, group: 'g' });
    const s = await c.stats();
    assert.equal(s.trashBytes, 0, `sweep ${i}: trash converged`);
    assert.equal(s.groups['g']!.stagingBytes, 0);
    assert.ok((await c.getBuffer('survivor'))!.equals(survivor), `sweep ${i}: intact entry untouched`);
    await c.close();
  }

  // The journaled entry ended offline exactly once; the other survives.
  const final = await openCache({ dir, group: 'g' });
  t.after(() => final.close());
  assert.ok((await final.getBuffer('survivor'))!.equals(survivor));
  assert.equal(await final.has('victim'), false);
  assert.deepEqual(fs.readdirSync(path.join(dir, 'reclaims')), [], 'journals resolved');
  assert.deepEqual(fs.readdirSync(path.join(dir, 'trash')), []);
});
