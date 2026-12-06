import assert from 'node:assert/strict';
import { fork, spawnSync, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { openCache } from '../src/index.js';
import { keyHashOf } from '../src/layout.js';
import { sessionIsLive } from '../src/recovery.js';
import { processStartTime } from '../src/process.js';
import type { SessionRecord } from '../src/policy.js';
import { cleanup, deriveArtifact, KiB, makeClock, makeTempDir } from './util.js';

const CRASH_HELPER = fileURLToPath(new URL('../testhelpers/crash-writer.js', import.meta.url));
const SESSION_HELPER = fileURLToPath(new URL('../testhelpers/session-cases.js', import.meta.url));

const STALE_MS = 150;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitUntil(cond: () => boolean, timeoutMs = 5000, label = 'condition'): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (cond()) return;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await sleep(20);
  }
}

interface Spawned {
  child: ChildProcess;
  output: string;
  waitFor: (marker: string, timeoutMs?: number) => Promise<void>;
  exited: Promise<number | null>;
}

function spawnHelper(helperPath: string, args: string[]): Spawned {
  const child = fork(helperPath, args, { stdio: ['ignore', 'pipe', 'inherit', 'ipc'] });
  const state = { output: '' };
  const waiters: { marker: string; resolve: () => void; reject: (err: Error) => void; timer: NodeJS.Timeout }[] = [];
  const exited = new Promise<number | null>((resolve) => child.once('exit', (code) => resolve(code)));

  child.stdout!.on('data', (chunk: Buffer) => {
    state.output += chunk.toString();
    for (const w of [...waiters]) {
      if (state.output.includes(w.marker)) {
        clearTimeout(w.timer);
        const i = waiters.indexOf(w);
        if (i >= 0) waiters.splice(i, 1);
        w.resolve();
      }
    }
  });
  child.on('exit', () => {
    for (const w of [...waiters]) {
      clearTimeout(w.timer);
      const i = waiters.indexOf(w);
      if (i >= 0) waiters.splice(i, 1);
      w.reject(new Error(`helper ${path.basename(helperPath)} [${args.join(' ')}] exited before "${w.marker}"; output: ${state.output}`));
    }
  });

  return {
    child,
    get output() {
      return state.output;
    },
    waitFor(marker: string, timeoutMs = 15_000): Promise<void> {
      if (state.output.includes(marker)) return Promise.resolve();
      return new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => {
          const i = waiters.findIndex((w) => w.marker === marker);
          if (i >= 0) waiters.splice(i, 1);
          reject(new Error(`timed out (${timeoutMs}ms) waiting for "${marker}"; output: ${state.output}`));
        }, timeoutMs);
        waiters.push({ marker, resolve, reject, timer });
      });
    },
    exited,
  };
}

function killChild(child: ChildProcess, signal: NodeJS.Signals = 'SIGKILL'): Promise<void> {
  return new Promise((resolve) => {
    if (child.exitCode !== null || child.signalCode !== null) {
      resolve();
      return;
    }
    child.once('exit', () => resolve());
    child.kill(signal);
  });
}

function readJsonFileSafe(p: string): unknown {
  return JSON.parse(fs.readFileSync(p, 'utf8'));
}

// ---------------------------------------------------------------------------
// 1. Pause (SIGSTOP) past the lock-age threshold: the live holder keeps the
//    mutex; a short-timeout contender must give up instead of stealing it.
// ---------------------------------------------------------------------------

test('pause: a live lock holder stopped past lockStaleMs keeps mutual exclusion', async (t) => {
  const dir = makeTempDir();
  const kids: ChildProcess[] = [];
  t.after(() => {
    for (const c of kids) {
      try {
        c.kill('SIGKILL');
      } catch {
        /* already gone */
      }
    }
    cleanup(dir);
  });

  const holder = spawnHelper(SESSION_HELPER, ['lockhold', dir, String(STALE_MS), '10000']);
  kids.push(holder.child);
  await holder.waitFor('LOCKED');

  const ownerFile = path.join(dir, 'lock', 'owner.json');
  const ownerBefore = readJsonFileSafe(ownerFile) as { pid: number; token: string };
  assert.equal(ownerBefore.pid, holder.child.pid);
  assert.deepEqual(fs.readdirSync(path.join(dir, 'lock')), ['owner.json'], 'only the owner record exists');

  // Freeze the holder well beyond the stale threshold.
  holder.child.kill('SIGSTOP');
  await sleep(500);

  // A probe whose wait is shorter than the time already elapsed must NOT
  // break the lock: the owner incarnation is still alive (stopped).
  const probe = spawnHelper(SESSION_HELPER, ['locktry', dir, String(STALE_MS), '1200', '20']);
  kids.push(probe.child);
  const probeCode = await probe.exited;
  assert.equal(probeCode, 0, probe.output);
  assert.match(probe.output, /TIMEOUT E_CACHE_LOCKED/, `probe should time out, got: ${probe.output}`);
  assert.doesNotMatch(probe.output, /ACQUIRED/);

  // The holder's owner record is untouched and the lock directory is intact.
  const ownerAfterProbe = readJsonFileSafe(ownerFile) as { pid: number; token: string };
  assert.equal(ownerAfterProbe.token, ownerBefore.token, 'no takeover happened while holder was paused');
  assert.equal(ownerAfterProbe.pid, holder.child.pid);
  assert.ok(fs.existsSync(path.join(dir, 'lock')), 'lock directory still owned by the paused holder');
});

// ---------------------------------------------------------------------------
// 2. Force-kill: a contender already waiting takes over; exactly one holder
//    owns the lock afterwards and release removes only its own lock.
// ---------------------------------------------------------------------------

test('force-kill: a waiting contender takes over after SIGKILL with a single holder', async (t) => {
  const dir = makeTempDir();
  const kids: ChildProcess[] = [];
  t.after(() => {
    for (const c of kids) {
      try {
        c.kill('SIGKILL');
      } catch {
        /* already gone */
      }
    }
    cleanup(dir);
  });

  const holder = spawnHelper(SESSION_HELPER, ['lockhold', dir, String(STALE_MS), '10000']);
  kids.push(holder.child);
  await holder.waitFor('LOCKED');
  const ownerFile = path.join(dir, 'lock', 'owner.json');
  const holderOwner = readJsonFileSafe(ownerFile) as { pid: number; token: string };

  holder.child.kill('SIGSTOP');
  await sleep(300);

  // A long-timeout waiter starts queuing while the holder is frozen.
  const waiter = spawnHelper(SESSION_HELPER, ['locktry', dir, String(STALE_MS), '8000', '300']);
  kids.push(waiter.child);
  await sleep(400);
  assert.equal(waiter.child.exitCode, null, 'waiter is still queued');
  assert.ok(!waiter.output.includes('ACQUIRED'), 'waiter has not stolen the live lock');

  // Strong kill of the holder; the reaped pid must be detected immediately.
  await killChild(holder.child);
  await waiter.waitFor('ACQUIRED', 8000);

  // During its critical section the sole owner record is the waiter's.
  await waitUntil(() => {
    try {
      return (readJsonFileSafe(ownerFile) as { pid: number }).pid === waiter.child.pid;
    } catch {
      return false;
    }
  }, 3000, 'waiter owner record');
  const newOwner = readJsonFileSafe(ownerFile) as { pid: number; token: string };
  assert.equal(newOwner.pid, waiter.child.pid);
  assert.notEqual(newOwner.token, holderOwner.token, 'fresh acquisition token after takeover');
  assert.equal(fs.readdirSync(path.join(dir, 'lock')).length, 1, 'exactly one lock directory/owner at takeover');

  await waiter.waitFor('RELEASED', 5000);
  const code = await waiter.exited;
  assert.equal(code, 0, waiter.output);
  assert.equal(fs.existsSync(path.join(dir, 'lock')), false, 'token-checked release removed the lock');
});

// ---------------------------------------------------------------------------
// 3. Repeated kill/takeover rounds never strand or duplicate the lock.
// ---------------------------------------------------------------------------

test('repeated SIGKILL takeovers keep one clean lock and every contender exits ok', async (t) => {
  const dir = makeTempDir();
  const kids: ChildProcess[] = [];
  t.after(() => {
    for (const c of kids) {
      try {
        c.kill('SIGKILL');
      } catch {
        /* already gone */
      }
    }
    cleanup(dir);
  });

  for (let round = 0; round < 3; round++) {
    const holder = spawnHelper(SESSION_HELPER, ['lockhold', dir, String(STALE_MS), '10000']);
    kids.push(holder.child);
    await holder.waitFor('LOCKED');

    const waiter = spawnHelper(SESSION_HELPER, ['locktry', dir, String(STALE_MS), '8000', '40']);
    kids.push(waiter.child);
    await sleep(150);

    await killChild(holder.child);
    await waiter.waitFor('RELEASED', 8000);
    const code = await waiter.exited;
    assert.equal(code, 0, `round ${round}: ${waiter.output}`);
    assert.equal(fs.existsSync(path.join(dir, 'lock')), false, `round ${round}: lock released`);
  }
});

// ---------------------------------------------------------------------------
// 4. Many processes contending simultaneously serialize through the mutex.
// ---------------------------------------------------------------------------

test('concurrent contenders all complete critical sections without lock corruption', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));

  const procs = Array.from({ length: 4 }, () =>
    spawnHelper(SESSION_HELPER, ['lockchurn', dir, String(STALE_MS), '15000', '6', '5']),
  );
  const results = await Promise.all(procs.map(async (p) => ({ code: await p.exited, output: p.output })));
  for (const [i, r] of results.entries()) {
    assert.equal(r.code, 0, `contender ${i} failed: ${r.output}`);
    assert.match(r.output, /DONE/, `contender ${i} finished all rounds: ${r.output}`);
    for (let round = 0; round < 6; round++) {
      assert.ok(r.output.includes(`ROUND ${round}`), `contender ${i} ran round ${round}: ${r.output}`);
    }
  }
  assert.equal(fs.existsSync(path.join(dir, 'lock')), false);
});

// ---------------------------------------------------------------------------
// 5. Session identity uses pid + process start incarnation.
// ---------------------------------------------------------------------------

test('process incarnation detects a recycled pid while accepting a stopped/live one', () => {
  const selfStart = processStartTime(process.pid);
  assert.equal(typeof selfStart, 'number');
  assert.ok((selfStart ?? 0) > 0);

  const live = { pid: process.pid, pidStart: selfStart, group: 'g', startedAt: 1 };
  assert.equal(sessionIsLive(live), true, 'same pid + start time is the live session');
  assert.equal(sessionIsLive({ ...live, pidStart: (selfStart ?? 0) + 1 }), false, 'different start = pid reused');
  assert.equal(sessionIsLive({ ...live, pidStart: null }), true, 'missing incarnation falls back to pid liveness');
  assert.equal(sessionIsLive({ pid: 2_000_000_000, pidStart: null, group: 'g', startedAt: 1 }), false);

  const exited = spawnSync(process.execPath, ['-e', 'process.exit(0)']);
  assert.equal(exited.status, 0);
  assert.equal(
    sessionIsLive({ pid: exited.pid!, pidStart: null, group: 'g', startedAt: 1 }),
    false,
    'a reaped child pid is dead',
  );
});

// ---------------------------------------------------------------------------
// 6. The headline admission fix: a long-lived client never reopens the
//    directory. At the next write admission a dead session whose pid was
//    reused is reaped (reservations + leases + staging), while live paused
//    sessions keep their reservations and lease protection.
// ---------------------------------------------------------------------------

test('pid reuse: write admission reaps the dead session and preserves live sessions', async (t) => {
  const dir = makeTempDir();
  const kids: ChildProcess[] = [];
  t.after(() => {
    for (const c of kids) {
      try {
        c.kill('SIGKILL');
      } catch {
        /* already gone */
      }
    }
    cleanup(dir);
  });

  const clock = makeClock();
  const CONFIG = { totalBudget: 768 * KiB, guarantees: { g: 768 * KiB } };
  const cache = await openCache({ dir, group: 'g', config: CONFIG, now: clock.now });
  t.after(() => {
    void cache.close().catch(() => undefined);
  });

  // Published fixtures with deterministic LRU order via the injected clock.
  await cache.put('keep', deriveArtifact('keep', 64 * KiB));
  clock.tick(1000);
  await cache.put('deadpin', deriveArtifact('deadpin', 64 * KiB));
  clock.tick(1000);

  // Live reader holding a lease on "keep" (must survive reconciliation).
  const reader = spawnHelper(CRASH_HELPER, ['hold', dir, 'g', 'keep']);
  kids.push(reader.child);
  await reader.waitFor('HELD yes', 8000);

  // Live paused writer: admitted 128 KiB reservation + partial staging.
  const liveWriter = spawnHelper(CRASH_HELPER, [
    'slowput',
    dir,
    'g',
    'livewrite',
    String(128 * KiB),
    String(4 * KiB),
    '25',
  ]);
  kids.push(liveWriter.child);
  await liveWriter.waitFor('WRITING', 8000);
  liveWriter.child.kill('SIGSTOP');
  await sleep(300);

  // Dead writer: admitted 128 KiB reservation, killed mid-transmission.
  const deadWriter = spawnHelper(CRASH_HELPER, [
    'slowput',
    dir,
    'g',
    'deadwrite',
    String(128 * KiB),
    String(4 * KiB),
    '10',
  ]);
  kids.push(deadWriter.child);
  await deadWriter.waitFor('WRITING', 8000);
  await killChild(deadWriter.child);

  const sessionsDir = path.join(dir, 'sessions');
  const deadSessionFile = fs.readdirSync(sessionsDir).find((name) => {
    const rec = readJsonFileSafe(path.join(sessionsDir, name)) as { pid: number };
    return rec.pid === deadWriter.child.pid;
  });
  assert.ok(deadSessionFile, 'dead writer registered a session');
  const deadSessionId = deadSessionFile!.slice(0, -'.json'.length);
  const deadRec = readJsonFileSafe(path.join(sessionsDir, deadSessionFile!)) as SessionRecord;
  assert.equal(typeof deadRec.pidStart, 'number', 'session record carries the process incarnation');

  // The dead session also had a read lease on "deadpin".
  const deadPinHash = keyHashOf('deadpin');
  const keepHash = keyHashOf('keep');
  const deadLeaseDir = path.join(dir, 'leases', deadSessionId);
  fs.mkdirSync(deadLeaseDir, { recursive: true });
  fs.writeFileSync(
    path.join(deadLeaseDir, 'dead-lease.json'),
    JSON.stringify({ key: 'deadpin', keyHash: deadPinHash, session: deadSessionId, pid: deadWriter.child.pid, createdAt: Date.now() }),
  );

  // A live decoy process now "owns" the recycled pid number. We cannot make
  // the kernel reuse the exact pid on demand, so reproduce the exact disk
  // state of reuse: the session record points at the decoy's live pid while
  // retaining the dead writer's incarnation start time.
  const decoy = spawnHelper(SESSION_HELPER, ['idle']);
  kids.push(decoy.child);
  await decoy.waitFor('IDLE_PID', 5000);
  const decoyPid = decoy.child.pid!;
  const decoyStart = processStartTime(decoyPid);
  assert.ok(decoyStart !== null);
  assert.notEqual(decoyStart, deadRec.pidStart, 'decoy is a different incarnation');
  const reusedRecord = { ...deadRec, pid: decoyPid };
  fs.writeFileSync(path.join(sessionsDir, deadSessionFile!), JSON.stringify(reusedRecord));
  assert.equal(sessionIsLive(reusedRecord), false, 'incarnation mismatch => old session is dead despite a live pid');

  // The long-lived handle performs its next write admission WITHOUT reopening.
  await cache.put('trigger', deriveArtifact('trigger', 64 * KiB));

  // Dead session state is gone: registry record, staging tree and lease tree.
  assert.equal(fs.existsSync(path.join(sessionsDir, deadSessionFile!)), false, 'dead session record removed');
  assert.equal(fs.existsSync(path.join(dir, 'staging', deadSessionId)), false, 'dead staging cleaned');
  assert.equal(fs.existsSync(path.join(dir, 'leases', deadSessionId)), false, 'dead leases cleaned');

  // Only the live paused writer's 128 KiB reservation remains counted.
  const statsAfterReap = await cache.stats();
  assert.equal(statsAfterReap.groups['g']!.stagingBytes, 128 * KiB, 'dead reservation released, live one kept');

  // The only admitted-but-uncommitted write left on disk is the live paused
  // writer's. The long-lived main handle also keeps its own (now empty)
  // per-session staging directory after its commits.
  const stagingRecords: { dir: string; rec: { key: string; size: number; tmpPath: string } }[] = [];
  for (const sessionDirName of fs.readdirSync(path.join(dir, 'staging'))) {
    const sessionDir = path.join(dir, 'staging', sessionDirName);
    for (const name of fs.readdirSync(sessionDir)) {
      if (!name.endsWith('.json')) continue;
      const rec = readJsonFileSafe(path.join(sessionDir, name)) as { key: string; size: number; tmpPath: string };
      stagingRecords.push({ dir: sessionDirName, rec });
    }
  }
  assert.deepEqual(
    stagingRecords.map((r) => ({ key: r.rec.key, size: r.rec.size })),
    [{ key: 'livewrite', size: 128 * KiB }],
    "only the live paused reservation's intent record remains",
  );
  const liveRecord = stagingRecords[0]!.rec;
  assert.ok(fs.existsSync(liveRecord.tmpPath), 'paused live writer payload and reservation preserved');

  // Lease set now contains only the live reader's lease on "keep".
  const leaseRecords: { keyHash: string; session: string }[] = [];
  for (const sessionDir of fs.readdirSync(path.join(dir, 'leases'))) {
    for (const name of fs.readdirSync(path.join(dir, 'leases', sessionDir))) {
      leaseRecords.push(readJsonFileSafe(path.join(dir, 'leases', sessionDir, name)) as { keyHash: string; session: string });
    }
  }
  assert.deepEqual(
    leaseRecords.map((r) => r.keyHash).sort(),
    [keepHash],
    'only the live session lease remains',
  );
  assert.ok(leaseRecords.every((r) => r.session !== deadSessionId));

  // The released dead lease no longer pins deadpin: a further admission that
  // needs 64 KiB reclaims the coldest unprotected entry, while the live
  // lease keeps "keep" protected.
  await cache.put('force', deriveArtifact('force', 512 * KiB));
  assert.equal(await cache.has('deadpin'), false, 'dead session lease released -> deadpin reclaimable');
  assert.equal(await cache.has('keep'), true, 'live session lease still protects keep');
  assert.ok((await cache.getBuffer('trigger'))!.equals(deriveArtifact('trigger', 64 * KiB)));

  // Resume the paused live writer: its preserved reservation commits and the
  // process closes its own session normally.
  liveWriter.child.kill('SIGCONT');
  await liveWriter.waitFor('COMMITTED', 15_000);
  const liveCode = await liveWriter.exited;
  assert.equal(liveCode, 0, liveWriter.output);
  const liveBuf = await cache.getBuffer('livewrite');
  assert.equal(liveBuf?.length, 128 * KiB, 'paused writer completed after resume');

  // The live reader and the decoy are still healthy and get killed by teardown.
  assert.equal(reader.child.exitCode, null, 'live lease holder was never reaped');
  assert.equal(decoy.child.exitCode, null, 'pid-reuse decoy still alive');
  await killChild(reader.child);
  await killChild(decoy.child);
});
