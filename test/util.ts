import { fork, type ChildProcess } from 'node:child_process';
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

const CRASH_WRITER = fileURLToPath(new URL('../testhelpers/crash-writer.js', import.meta.url));

/**
 * Start the crash-writer helper process and wait until it prints one of
 * its markers (`WRITING`, `HELD yes`, `COMMITTED`, ...).
 */
export function spawnCacheHelper(
  args: string[],
): { child: ChildProcess; waitFor: (marker: string) => Promise<void> } {
  const child = fork(CRASH_WRITER, args, { stdio: ['ignore', 'pipe', 'inherit', 'ipc'] });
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

/** SIGKILL a helper process and wait for it to be gone. */
export function killHelper(child: ChildProcess): Promise<void> {
  return new Promise((resolve) => {
    child.once('exit', () => resolve());
    child.kill('SIGKILL');
  });
}

/** Read the on-disk index record of a key (null when absent). */
export function readIndexMeta(
  dir: string,
  key: string,
): { objectName?: string; keyHash: string; digest: string; size: number } | null {
  const p = path.join(dir, 'index', `${sha256(Buffer.from(key, 'utf8'))}.json`);
  try {
    return JSON.parse(fs.readFileSync(p, 'utf8'));
  } catch {
    return null;
  }
}

/** Flip the first byte of a stored payload in place (same length). */
export function corruptObject(dir: string, objectName: string): void {
  const p = path.join(dir, 'objects', objectName);
  const fd = fs.openSync(p, 'r+');
  try {
    const one = Buffer.alloc(1);
    fs.readSync(fd, one, 0, 1, 0);
    one[0] = one[0]! ^ 0xff;
    fs.writeSync(fd, one, 0, 1, 0);
  } finally {
    fs.closeSync(fd);
  }
}
