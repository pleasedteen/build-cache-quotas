#!/usr/bin/env node
/**
 * Regenerate the binary artifact fixtures under fixtures/artifacts/.
 * Content is deterministic: block N of file F is sha256("<name>:<N>"), so
 * fixtures are reproducible and this script is idempotent.
 */
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
const outDir = path.join(root, 'fixtures', 'artifacts');

const KiB = 1024;
const SIZES = {
  'alpha-64k.bin': 64 * KiB,
  'beta-96k.bin': 96 * KiB,
  'gamma-128k.bin': 128 * KiB,
  'delta-160k.bin': 160 * KiB,
  'epsilon-192k.bin': 192 * KiB,
  'zeta-256k.bin': 256 * KiB,
  'eta-320k.bin': 320 * KiB,
  'theta-512k.bin': 512 * KiB,
};

function content(name, size) {
  const blocks = [];
  let remaining = size;
  let n = 0;
  while (remaining > 0) {
    const block = createHash('sha256').update(`${name}:${n}`).digest();
    blocks.push(block.subarray(0, Math.min(32, remaining)));
    remaining -= 32;
    n += 1;
  }
  return Buffer.concat(blocks);
}

fs.mkdirSync(outDir, { recursive: true });
const manifest = {};
for (const [name, size] of Object.entries(SIZES)) {
  const buf = content(name, size);
  fs.writeFileSync(path.join(outDir, name), buf);
  manifest[name] = { size, sha256: createHash('sha256').update(buf).digest('hex') };
}
fs.writeFileSync(
  path.join(root, 'fixtures', 'manifest.json'),
  JSON.stringify(manifest, null, 2) + '\n',
);
console.log(`wrote ${Object.keys(manifest).length} fixtures to ${outDir}`);
