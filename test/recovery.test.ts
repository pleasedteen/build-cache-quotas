import assert from 'node:assert/strict';
import { fork, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { openCache } from '../src/index.js';
import { cleanup, deriveArtifact, KiB, makeTempDir } from './util.js';

const HELPER = fileURLToPath(new URL('../testhelpers/crash-writer.js', import.meta.url));
const CONFIG = { totalBudget: 256 * KiB, guarantees: { g: 256 * KiB } };

function spawnHelper(args: string[]): { child: ChildProcess; waitFor: (marker: string) => Promise<void> } {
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

test('recovery after SIGKILL cleans staging and keeps published artifacts', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  const before = await openCache({ dir, group: 'g', config: CONFIG });
  const keepPayload = deriveArtifact('keep', 64 * KiB);
  await before.put('keep', keepPayload);
  await before.close();

  // A writer starts a slow 128 KiB write and is killed mid-transmission.
  const slow = spawnHelper(['slowput', dir, 'g', 'big', String(128 * KiB), String(4 * KiB), '10']);
  await slow.waitFor('WRITING');
  await kill(slow.child);

  // The next opener runs recovery.
  const after = await openCache({ dir, group: 'g' });
  t.after(() => after.close());

  // Intact published artifacts survive untouched.
  assert.ok((await after.getBuffer('keep'))!.equals(keepPayload));

  // The interrupted write never became visible and its staging is cleaned.
  assert.equal(await after.has('big'), false);
  assert.equal(await after.getBuffer('big'), null);
  const stats = await after.stats();
  assert.equal(stats.groups['g']!.stagingBytes, 0, 'staging reservation released');
  assert.equal(stats.freeBytes, CONFIG.totalBudget - keepPayload.length);

  // No leftover staging files on disk.
  const stagingRoot = path.join(dir, 'staging');
  const leftovers = fs.readdirSync(stagingRoot);
  assert.deepEqual(leftovers, [], 'staging directory is empty after recovery');
});

test('recovery releases read leases held by a killed process', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  const cache = await openCache({ dir, group: 'g', config: CONFIG });
  await cache.put('pinned', deriveArtifact('pinned', 64 * KiB));
  await cache.put('filler', deriveArtifact('filler', 192 * KiB));

  // Another process takes a read lease on "pinned".
  const holder = spawnHelper(['hold', dir, 'g', 'pinned']);
  await holder.waitFor('HELD yes');

  // While the lease is held, reclamation cannot touch "pinned".
  await cache.put('extra', deriveArtifact('extra', 64 * KiB));
  assert.equal(await cache.has('pinned'), true);
  assert.equal(await cache.has('filler'), false, 'unprotected entry reclaimed instead');

  // Kill the reader; its lease must not protect the entry forever.
  await kill(holder.child);
  await cache.close();

  const recovered = await openCache({ dir, group: 'g' });
  t.after(() => recovered.close());
  await recovered.put('extra2', deriveArtifact('extra2', 192 * KiB));
  assert.equal(await recovered.has('pinned'), false, 'stale lease cleaned, entry reclaimed');
  assert.equal(await recovered.has('extra'), true);
});

test('a paused writer does not block readers or other writers', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  const cache = await openCache({ dir, group: 'g', config: CONFIG });
  await cache.put('seed', deriveArtifact('seed', 32 * KiB));
  t.after(() => cache.close());

  // Writer pauses mid-transmission (SIGSTOP, simulating a stalled process).
  const slow = spawnHelper(['slowput', dir, 'g', 'paused', String(64 * KiB), String(4 * KiB), '25']);
  await slow.waitFor('WRITING');
  slow.child.kill('SIGSTOP');
  t.after(() => {
    slow.child.kill('SIGCONT');
    slow.child.kill('SIGKILL');
  });

  // Reads still work while the writer is stopped.
  assert.ok(await cache.getBuffer('seed'));
  // And a write that fits the remaining space completes.
  await cache.put('meanwhile', deriveArtifact('meanwhile', 32 * KiB));
  assert.ok(await cache.getBuffer('meanwhile'));

  slow.child.kill('SIGCONT');
  await slow.waitFor('COMMITTED');
  assert.ok(await cache.getBuffer('paused'));
});
