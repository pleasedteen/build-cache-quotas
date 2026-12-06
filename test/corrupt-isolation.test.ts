import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import { DigestMismatchError, isOutOfSpace, openCache } from '../src/index.js';
import {
  cleanup,
  corruptObject,
  deriveArtifact,
  KiB,
  killHelper,
  makeClock,
  makeTempDir,
  readIndexMeta,
  spawnCacheHelper,
} from './util.js';

const CONFIG = { totalBudget: 256 * KiB, guarantees: { g: 256 * KiB } };

/** Publish `key`, then corrupt its stored payload (same byte length). */
async function putAndCorrupt(
  cache: Awaited<ReturnType<typeof openCache>>,
  dir: string,
  key: string,
  size: number,
): Promise<void> {
  await cache.put(key, deriveArtifact(key, size));
  const meta = readIndexMeta(dir, key);
  assert.ok(meta?.objectName, 'new publishes name their payload');
  corruptObject(dir, meta.objectName);
}

test('confirm() on a corrupt payload is not a hit, and an old handle keeps its copy', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const cache = await openCache({ dir, group: 'g', config: CONFIG, now: clock.now });
  t.after(() => cache.close());

  const payload = deriveArtifact('k', 64 * KiB);
  await cache.put('k', payload);

  // Two readers hold leases on the original payload.
  const oldReader = await cache.get('k');
  const other = await cache.get('k');
  assert.ok(oldReader && other);

  const meta = readIndexMeta(dir, 'k');
  assert.ok(meta?.objectName);
  corruptObject(dir, meta.objectName);

  // The corrupt copy is never a hit: confirm() must verify the digest.
  await assert.rejects(() => oldReader.confirm(), DigestMismatchError);

  // New lookups miss.
  assert.equal(await cache.get('k'), null);
  assert.equal(await cache.getBuffer('k'), null);
  assert.equal(await cache.has('k'), false);

  // The active readers that already hold a path can still access their
  // original copy: the file stays at the same path while any lease is
  // alive (they see the bytes as-is; verification faithfully reports them
  // as corrupt rather than as a hit).
  assert.ok(fs.existsSync(oldReader.path), 'old reader path still valid');
  assert.ok(fs.existsSync(other.path), 'second reader path still valid');

  // The retired copy keeps consuming the budget until the last lease ends.
  let stats = await cache.stats();
  assert.equal(stats.retiredBytes, 64 * KiB, 'retired bytes stay budgeted');
  assert.equal(stats.freeBytes, CONFIG.totalBudget - 64 * KiB);

  await oldReader.release();
  stats = await cache.stats();
  assert.equal(stats.retiredBytes, 64 * KiB, 'still pinned by the other reader');
  assert.ok(fs.existsSync(other.path), 'other reader still has its path');

  await other.release();
  stats = await cache.stats();
  assert.equal(stats.retiredBytes, 0, 'last lease release cleans the retired copy');
  assert.equal(stats.freeBytes, CONFIG.totalBudget, 'space freed');

  // With the last lease gone, the retired payload is removed from disk.
  assert.equal(fs.existsSync(oldReader.path), false, 'retired file cleaned up');
  assert.equal(await cache.get('k'), null);
});

test('identical re-publish of a corrupt entry re-sends a fresh, verified copy', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'g', config: CONFIG });
  t.after(() => cache.close());

  const payload = deriveArtifact('k', 64 * KiB);
  await cache.put('k', payload);
  await putAndCorrupt(cache, dir, 'k', 64 * KiB);

  // Not a hit: the corrupt copy is replaced by a fresh copy that passes
  // digest verification, with room to spare.
  const again = await cache.put('k', payload);
  assert.equal(again.alreadyCached, false, 'corrupt incumbent is not an idempotent hit');
  assert.ok((await cache.getBuffer('k'))!.equals(payload), 'new reader gets a verified copy');

  // Re-publishing again now is a genuine idempotent hit.
  const third = await cache.put('k', payload);
  assert.equal(third.alreadyCached, true);

  const stats = await cache.stats();
  assert.equal(stats.retiredBytes, 0);
  assert.equal(stats.groups['g']!.publishedBytes, 64 * KiB);
});

test('corrupt but pinned with spare space: fresh copy is published immediately', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  // Two copies fit side by side: the pinned old copy plus a fresh one.
  const config = { totalBudget: 128 * KiB, guarantees: { g: 128 * KiB } };
  const cache = await openCache({ dir, group: 'g', config });
  t.after(() => cache.close());

  const payload = deriveArtifact('k', 64 * KiB);
  await cache.put('k', payload);
  const oldReader = await cache.get('k');
  assert.ok(oldReader);
  const meta = readIndexMeta(dir, 'k');
  assert.ok(meta?.objectName);
  corruptObject(dir, meta.objectName);

  // Discovering corruption makes new queries miss, but the old reader's
  // copy stays readable and budgeted.
  await assert.rejects(() => oldReader.confirm(), DigestMismatchError);
  assert.equal(await cache.get('k'), null);
  assert.equal(await cache.getBuffer('k'), null);
  assert.ok(fs.existsSync(oldReader.path));
  let stats = await cache.stats();
  assert.equal(stats.retiredBytes, 64 * KiB);

  // Identical re-publish is not a hit; with space for a second copy it
  // succeeds immediately.
  const res = await cache.put('k', payload);
  assert.equal(res.alreadyCached, false);
  const newReader = await cache.get('k');
  assert.ok(newReader);
  assert.ok((await newReader.read()).equals(payload), 'new reader gets verified bytes');

  stats = await cache.stats();
  assert.equal(stats.retiredBytes, 64 * KiB, 'old copy still pinned and budgeted');
  assert.equal(stats.freeBytes, 0, 'both copies are budgeted');

  // The old handle still has its own path; releasing it only drops the
  // old copy, leaving the new one published.
  assert.ok(fs.existsSync(oldReader.path));
  await newReader.release();
  await oldReader.release();
  stats = await cache.stats();
  assert.equal(stats.retiredBytes, 0);
  assert.equal(stats.groups['g']!.publishedBytes, 64 * KiB);
  assert.ok((await cache.getBuffer('k'))!.equals(payload));
});

test('corrupt but pinned: fresh copy fits only because the old copy is retired', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  // Exactly one artifact fits: the old and the new copy cannot coexist
  // unless the old (pinned) copy is accounted as retired.
  const config = { totalBudget: 64 * KiB, guarantees: { g: 64 * KiB } };
  const cache = await openCache({ dir, group: 'g', config });
  t.after(() => cache.close());

  const payload = deriveArtifact('k', 64 * KiB);
  await cache.put('k', payload);
  const oldReader = await cache.get('k');
  assert.ok(oldReader);
  const meta = readIndexMeta(dir, 'k');
  assert.ok(meta?.objectName);
  corruptObject(dir, meta.objectName);

  // The old reader's confirm discovers the corruption: not a hit, and the
  // index entry is withdrawn so new lookups miss. The corrupted bytes are
  // still budgeted for the reader that holds a path to them.
  await assert.rejects(() => oldReader.confirm(), DigestMismatchError);
  assert.equal(await cache.get('k'), null);
  const stats = await cache.stats();
  assert.equal(stats.retiredBytes, 64 * KiB);
  assert.equal(stats.freeBytes, 0);

  // A re-publish cannot fit while the retired copy holds the budget: the
  // failure is identifiable and the old copy is untouched.
  const err = await cache
    .put('k', payload)
    .then(() => null)
    .catch((e: unknown) => e);
  assert.ok(isOutOfSpace(err), 'identifiable out-of-space');
  assert.ok((err as { code?: string }).code === 'E_CACHE_NOSPC');

  // Release the old reader: the retired copy is cleaned and the budget
  // is free again, so the re-publish succeeds.
  await oldReader.release();
  const stats2 = await cache.stats();
  assert.equal(stats2.retiredBytes, 0);
  const res = await cache.put('k', payload);
  assert.equal(res.alreadyCached, false);
  assert.ok((await cache.getBuffer('k'))!.equals(payload));
});

test('two readers: only the latest copy is addressable, the old handle cannot affect it', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const cache = await openCache({ dir, group: 'g', config: CONFIG, now: clock.now });
  t.after(() => cache.close());

  const payload = deriveArtifact('k', 32 * KiB);
  await cache.put('k', payload);
  const oldReader = await cache.get('k');
  assert.ok(oldReader);
  const oldMeta = readIndexMeta(dir, 'k');
  assert.ok(oldMeta?.objectName);
  corruptObject(dir, oldMeta.objectName);

  // The old reader discovers the corruption via confirm(): not a hit. The
  // old copy is retired; new lookups miss until a fresh copy is published.
  await assert.rejects(() => oldReader.confirm(), DigestMismatchError);
  assert.equal(await cache.get('k'), null);
  await cache.put('k', payload);
  const newMeta = readIndexMeta(dir, 'k');
  assert.ok(newMeta?.objectName);
  assert.notEqual(newMeta.objectName, oldMeta.objectName, 'fresh payload name');

  const newReader = await cache.get('k');
  assert.ok(newReader);
  assert.ok((await newReader.read()).equals(payload), 'new reader gets verified bytes');

  // Old handle's confirm must fail (its payload is corrupt) and must not
  // touch the new copy.
  clock.tick();
  await assert.rejects(() => oldReader.confirm(), DigestMismatchError);
  assert.ok((await cache.getBuffer('k'))!.equals(payload), 'new copy still intact');
  assert.equal(await cache.has('k'), true);

  // Old handle's release only drops the old retired copy, not the new one.
  await oldReader.release();
  assert.ok((await cache.getBuffer('k'))!.equals(payload), 'new copy survives old release');
  const stats = await cache.stats();
  assert.equal(stats.retiredBytes, 0, 'old copy cleaned on its own release');
  await newReader.release();
});

test('readers in separate processes: a killed old reader unblocks cleanup', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'g', config: CONFIG });
  t.after(() => cache.close());

  const payload = deriveArtifact('k', 32 * KiB);
  await cache.put('k', payload);

  // A second process holds a lease and corrupts its own copy.
  const reader = spawnCacheHelper(['getcorrupt', dir, 'g', 'k']);
  await reader.waitFor('HELD yes');
  await reader.waitFor('CORRUPTED yes');
  await reader.waitFor('RESULT miss');

  // New lookups miss; the corrupt copy is retired and budgeted.
  assert.equal(await cache.get('k'), null);
  let stats = await cache.stats();
  assert.equal(stats.retiredBytes, 32 * KiB);
  assert.equal(stats.freeBytes, CONFIG.totalBudget - 32 * KiB);

  // A live reader keeps it budgeted even if we try to publish again.
  assert.equal(await cache.has('k'), false);

  // Kill the old reader. Its session is recovered on the next open.
  await killHelper(reader.child);
  await cache.close();

  const recovered = await openCache({ dir, group: 'g' });
  t.after(() => recovered.close());
  stats = await recovered.stats();
  assert.equal(stats.retiredBytes, 0, 'dead session lease cleaned, retired copy dropped');
  assert.equal(stats.freeBytes, CONFIG.totalBudget);

  const again = await recovered.put('k', payload);
  assert.equal(again.alreadyCached, false);
  assert.ok((await recovered.getBuffer('k'))!.equals(payload));
});

test('confirm() in another process only ever affects its own snapshot', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'g', config: CONFIG });
  t.after(() => cache.close());

  const payload = deriveArtifact('k', 32 * KiB);
  await cache.put('k', payload);
  await putAndCorrupt(cache, dir, 'k', 32 * KiB);

  // Another process opens the (now corrupt, but indexed) key: confirm().
  const confirmer = spawnCacheHelper(['confirm', dir, 'g', 'k']);
  await confirmer.waitFor('CONFIRMED no E_CACHE_DIGEST');
  await confirmer.waitFor('DONE');

  // It reported a miss, and the entry is gone for everyone.
  assert.equal(await cache.has('k'), false);
  assert.equal(await cache.getBuffer('k'), null);
});
