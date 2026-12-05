import { createHash } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const KiB = 1024;

const here = path.dirname(fileURLToPath(import.meta.url));
export const FIXTURES_DIR = path.resolve(here, '../../fixtures/artifacts');
export const MANIFEST: Record<string, { size: number; sha256: string }> = JSON.parse(
  fs.readFileSync(path.join(FIXTURES_DIR, '..', 'manifest.json'), 'utf8'),
);

export function fixtureBuffer(name: string): Buffer {
  return fs.readFileSync(path.join(FIXTURES_DIR, name));
}

/**
 * Deterministic pseudo artifact of arbitrary size, derived from the
 * project fixtures: block i is sha256(fixture-block-i | seed). Tests get
 * unlimited distinct artifacts while staying fixture-based.
 */
export function deriveArtifact(seed: string, size: number): Buffer {
  const base = fixtureBuffer('gamma-128k.bin');
  const out: Buffer[] = [];
  let remaining = size;
  for (let i = 0; remaining > 0; i++) {
    const h = createHash('sha256');
    h.update(base.subarray((i * 32) % base.length, ((i * 32) % base.length) + 32));
    h.update(seed, 'utf8');
    h.update(String(i), 'utf8');
    const block = h.digest();
    out.push(block.subarray(0, Math.min(32, remaining)));
    remaining -= 32;
  }
  return Buffer.concat(out);
}

export function sha256(buf: Buffer): string {
  return createHash('sha256').update(buf).digest('hex');
}

export function makeTempDir(prefix = 'build-cache-test-'): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

export function cleanup(dir: string): void {
  fs.rmSync(dir, { recursive: true, force: true });
}

/** Deterministic clock shared by cache instances in a test. */
export function makeClock(start = 1_000_000): { now: () => number; tick: (ms?: number) => void } {
  let t = start;
  return {
    now: () => t,
    tick: (ms = 1) => {
      t += ms;
    },
  };
}
