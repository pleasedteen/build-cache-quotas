import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { openCache } from '../src/index.js';
import { cleanup, deriveArtifact, KiB, makeTempDir } from './util.js';

const CONFIG = { totalBudget: 1024 * KiB, guarantees: { g: 1024 * KiB } };

test('a hit only counts when the content passes digest verification', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'g', config: CONFIG });
  t.after(() => cache.close());

  const payload = deriveArtifact('victim', 64 * KiB);
  await cache.put('victim', payload);
  assert.ok(await cache.getBuffer('victim'), 'intact entry is a hit');

  // Corrupt one byte of the stored payload (simulated disk corruption).
  const objectsDir = path.join(dir, 'objects');
  const [objectFile] = fs.readdirSync(objectsDir);
  const objectPath = path.join(objectsDir, objectFile!);
  const fd = fs.openSync(objectPath, 'r+');
  const one = Buffer.alloc(1);
  fs.readSync(fd, one, 0, 1, 0);
  one[0] = one[0]! ^ 0xff;
  fs.writeSync(fd, one, 0, 1, 0);
  fs.closeSync(fd);

  // The corrupt content fails verification -> reported as a miss, not a hit.
  assert.equal(await cache.getBuffer('victim'), null);
  assert.equal(await cache.has('victim'), false, 'corrupt entry is removed');

  // The key can be published again and reads healthy.
  await cache.put('victim', payload);
  assert.ok((await cache.getBuffer('victim'))!.equals(payload));
});

test('verify() on a leased artifact detects corruption', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const cache = await openCache({ dir, group: 'g', config: CONFIG });
  t.after(() => cache.close());

  await cache.put('k', deriveArtifact('k', 32 * KiB));
  const held = await cache.get('k');
  assert.ok(held);

  const fd = fs.openSync(held.path, 'r+');
  fs.writeSync(fd, Buffer.from([0xde]), 0, 1, 10);
  fs.closeSync(fd);

  await assert.rejects(() => held.verify(), /digest mismatch/i);
  await held.release();
  assert.equal(await cache.has('k'), false);
});
