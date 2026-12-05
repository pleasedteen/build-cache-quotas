import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import test from 'node:test';
import {
  CacheError,
  ConfigError,
  KeyConflictError,
  openCache,
} from '../src/index.js';
import {
  deriveArtifact,
  fixtureBuffer,
  KiB,
  makeClock,
  makeTempDir,
  MANIFEST,
  cleanup,
  sha256,
} from './util.js';

const CONFIG = { totalBudget: 4096 * KiB, guarantees: { mainline: 2048 * KiB, regression: 2048 * KiB } };

test('put/get roundtrip of every fixture with digest verification', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'mainline', config: CONFIG });
  t.after(() => cache.close());

  for (const [name, info] of Object.entries(MANIFEST)) {
    const buf = fixtureBuffer(name);
    const put = await cache.put(`fixture/${name}`, buf);
    assert.equal(put.size, info.size);
    assert.equal(put.digest, info.sha256);
    assert.equal(put.alreadyCached, false);

    const back = await cache.getBuffer(`fixture/${name}`);
    assert.ok(back, `expected hit for ${name}`);
    assert.equal(sha256(back), info.sha256);
    assert.ok(back.equals(buf));
  }
});

test('miss returns null and has() reflects presence', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'mainline', config: CONFIG });
  t.after(() => cache.close());

  assert.equal(await cache.get('nope'), null);
  assert.equal(await cache.getBuffer('nope'), null);
  assert.equal(await cache.has('nope'), false);

  await cache.put('yes', deriveArtifact('yes', 8 * KiB));
  assert.equal(await cache.has('yes'), true);
});

test('re-publishing identical content is an idempotent hit', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const cache = await openCache({ dir, group: 'mainline', config: CONFIG, now: clock.now });
  t.after(() => cache.close());

  const buf = deriveArtifact('same', 32 * KiB);
  const first = await cache.put('k', buf);
  clock.tick();
  const second = await cache.put('k', buf);
  assert.equal(first.alreadyCached, false);
  assert.equal(second.alreadyCached, true);
  assert.equal(second.digest, first.digest);
});

test('same key with different content raises KeyConflictError', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'mainline', config: CONFIG });
  t.after(() => cache.close());

  await cache.put('k', deriveArtifact('one', 16 * KiB));
  await assert.rejects(() => cache.put('k', deriveArtifact('two', 16 * KiB)), KeyConflictError);
});

test('stream puts require the declared size and validate it', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'mainline', config: CONFIG });
  t.after(() => cache.close());

  const buf = deriveArtifact('streamed', 48 * KiB);

  await assert.rejects(
    () => cache.put('s0', Readable.from([buf])),
    (err: unknown) => err instanceof CacheError && (err as CacheError).code === 'E_CACHE_SIZE',
  );

  const ok = await cache.put('s1', Readable.from([buf]), { size: buf.length });
  assert.equal(ok.digest, sha256(buf));
  assert.deepEqual(await cache.getBuffer('s1'), buf);

  await assert.rejects(
    () => cache.put('s2', Readable.from([buf]), { size: buf.length + 1 }),
    (err: unknown) => err instanceof CacheError && (err as CacheError).code === 'E_CACHE_SIZE',
  );
  assert.equal(await cache.has('s2'), false, 'aborted put leaves no entry');
});

test('config lifecycle: required once, then must match', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  await assert.rejects(() => openCache({ dir, group: 'mainline' }), ConfigError);

  const a = await openCache({ dir, group: 'mainline', config: CONFIG });
  // Reopen without config: uses the persisted one.
  const b = await openCache({ dir, group: 'regression' });
  // Reopen with the same config: fine.
  const c = await openCache({ dir, group: 'mainline', config: CONFIG });
  await a.close();
  await b.close();
  await c.close();

  await assert.rejects(
    () =>
      openCache({
        dir,
        group: 'mainline',
        config: { totalBudget: 1024 * KiB, guarantees: { mainline: 512 * KiB, regression: 512 * KiB } },
      }),
    ConfigError,
  );
});

test('guarantees must sum to the total budget', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  await assert.rejects(
    () =>
      openCache({
        dir,
        group: 'mainline',
        config: { totalBudget: 1000, guarantees: { mainline: 400, regression: 400 } },
      }),
    ConfigError,
  );
});

test('unknown group is rejected', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  await assert.rejects(() => openCache({ dir, group: 'mystery', config: CONFIG }), ConfigError);
});
