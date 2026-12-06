import assert from 'node:assert/strict';
import { fork, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  isOutOfSpace,
  openCache,
  QuotaResizeError,
  type CacheStats,
} from '../src/index.js';
import { keyHashOf } from '../src/layout.js';
import {
  cleanup,
  deriveArtifact,
  fixtureBuffer,
  KiB,
  makeClock,
  makeTempDir,
} from './util.js';

const HELPER = fileURLToPath(new URL('../testhelpers/quota-ctl.js', import.meta.url));

const A = 128 * KiB;
const CONFIG0 = {
  totalBudget: 1152 * KiB,
  guarantees: { mainline: 576 * KiB, regression: 576 * KiB },
};
const CONFIG1 = {
  totalBudget: 768 * KiB,
  guarantees: { mainline: 384 * KiB, regression: 384 * KiB },
};

// ---------------------------------------------------------------------
// Process helpers
// ---------------------------------------------------------------------

interface CtlProcess {
  child: ChildProcess;
  output: string;
  waitFor: (marker: string) => Promise<void>;
  exit: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  kill: () => Promise<void>;
}

function spawnCtl(args: string[]): CtlProcess {
  const child = fork(HELPER, args, { stdio: ['ignore', 'pipe', 'inherit', 'ipc'] });
  let output = '';
  const waiters: { marker: string; resolve: () => void; reject: (e: Error) => void }[] = [];
  child.stdout!.on('data', (chunk: Buffer) => {
    output += chunk.toString();
    for (const w of [...waiters]) {
      if (output.includes(w.marker)) {
        waiters.splice(waiters.indexOf(w), 1);
        w.resolve();
      }
    }
  });
  const exit = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) =>
    child.once('exit', (code, signal) => resolve({ code, signal })),
  );
  return {
    child,
    get output() {
      return output;
    },
    waitFor: (marker) =>
      new Promise<void>((resolve, reject) => {
        if (output.includes(marker)) return resolve();
        waiters.push({ marker, resolve, reject });
        child.once('exit', () => {
          if (!output.includes(marker)) {
            reject(new Error(`quota-ctl exited before "${marker}"; output: ${output}`));
          }
        });
      }),
    exit,
    kill: () =>
      new Promise<void>((resolve) => {
        child.once('exit', () => resolve());
        child.kill('SIGKILL');
      }),
  };
}

function ipcClient(child: ChildProcess): (op: string, args?: Record<string, unknown>) => Promise<any> {
  let seq = 0;
  const pending = new Map<number, { resolve: (m: any) => void; reject: (e: Error) => void }>();
  child.on('message', (m: any) => {
    if (m && typeof m.id === 'number' && pending.has(m.id)) {
      const p = pending.get(m.id)!;
      pending.delete(m.id);
      if (m.ok) p.resolve(m);
      else p.reject(Object.assign(new Error(m.message ?? 'ipc error'), { code: m.code }));
    }
  });
  child.once('exit', () => {
    for (const [, p] of pending) p.reject(new Error('ipc child exited'));
    pending.clear();
  });
  return (op, args = {}) =>
    new Promise<any>((resolve, reject) => {
      const id = ++seq;
      pending.set(id, { resolve, reject });
      child.send({ id, op, ...args });
    });
}

async function waitForReady(child: ChildProcess): Promise<any> {
  return await new Promise((resolve, reject) => {
    const onMsg = (m: any) => {
      if (m?.type === 'ready') {
        child.off('message', onMsg);
        resolve(m);
      }
    };
    child.on('message', onMsg);
    child.once('exit', (code) => reject(new Error(`watcher exited before ready (code ${code})`)));
  });
}

async function seedTwoGroups(
  t: test.TestContext,
  config: { totalBudget: number; guarantees: Record<string, number> } = CONFIG0,
) {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const mainline = await openCache({ dir, group: 'mainline', config, now: clock.now });
  const regression = await openCache({ dir, group: 'regression', now: clock.now });
  t.after(async () => {
    await mainline.close();
    await regression.close();
  });
  for (let i = 1; i <= 3; i++) {
    await mainline.put(`m${i}`, deriveArtifact(`m${i}`, A));
    clock.tick();
  }
  for (let i = 1; i <= 6; i++) {
    await regression.put(`r${i}`, deriveArtifact(`r${i}`, A));
    clock.tick();
  }
  return { dir, mainline, regression, clock };
}

function readConfig(dir: string): any {
  return JSON.parse(fs.readFileSync(path.join(dir, 'config.json'), 'utf8'));
}

function listNames(dir: string, sub: string): string[] {
  const p = path.join(dir, sub);
  return fs.existsSync(p) ? fs.readdirSync(p) : [];
}

// ---------------------------------------------------------------------
// Validation and basic switch
// ---------------------------------------------------------------------

test('reconfigure changes total budget and both guarantees in one call and rejects bad sums', async (t) => {
  const { dir, mainline, regression } = await seedTwoGroups(t);

  // Sum mismatch is a ConfigError and nothing is persisted.
  await assert.rejects(
    () =>
      mainline.reconfigure({
        totalBudget: 700 * KiB,
        guarantees: { mainline: 300 * KiB, regression: 300 * KiB }, // sums to 600
      }),
    (err: unknown) => err instanceof Error && (err as { code?: string }).code === 'E_CACHE_CONFIG',
  );
  assert.deepEqual(readConfig(dir), { version: 1, ...CONFIG0 });
  assert.equal((await regression.stats()).totalBudget, CONFIG0.totalBudget);

  // The atomic switch updates the persisted document in one write.
  const result = await mainline.reconfigure(CONFIG1);
  assert.equal(result.changed, true);
  assert.deepEqual(result.config, { version: 1, ...CONFIG1 });
  assert.deepEqual(readConfig(dir), { version: 1, ...CONFIG1 });
});

test('scale-down reclaims only the new borrow range, coldest-first; existing handles use the new quota', async (t) => {
  const { dir, mainline, regression } = await seedTwoGroups(t);

  const result = await mainline.reconfigure(CONFIG1);

  // New guarantees 384/384: mainline's 384 fits exactly; regression's 768
  // has r1,r2,r3 (coldest whole entries) as the new borrow range.
  assert.deepEqual(
    result.reclaimed.map((e) => e.key),
    ['r1', 'r2', 'r3'],
    'exactly the coldest entries beyond the NEW regression guarantee',
  );
  assert.equal(result.requiredBytes, CONFIG0.totalBudget - CONFIG1.totalBudget);
  assert.equal(result.freedBytes, 3 * A);

  for (const k of ['r1', 'r2', 'r3']) assert.equal(await regression.has(k), false, `${k} reclaimed`);
  for (const k of ['r4', 'r5', 'r6']) assert.equal(await regression.has(k), true, `${k} kept`);
  for (const k of ['m1', 'm2', 'm3']) assert.equal(await mainline.has(k), true, 'mainline untouched');

  // Payloads of survivors verify against the fixture-derived content.
  // Reading r6 (not r4) deliberately: a verified read refreshes LRU
  // access time, and r4 must remain the coldest survivor for the admission
  // assertion below.
  assert.ok((await regression.getBuffer('r6'))!.equals(deriveArtifact('r6', A)));
  assert.ok((await mainline.getBuffer('m2'))!.equals(deriveArtifact('m2', A)));

  // The regression handle was opened before the change and never reopened:
  // its stats now reflect the new total and both new floors.
  const stats = await regression.stats();
  assert.equal(stats.totalBudget, CONFIG1.totalBudget);
  assert.deepEqual(stats.guarantees, CONFIG1.guarantees);
  assert.equal(stats.freeBytes, 0, 'remaining objects fill the new 768 KiB budget');
  assert.equal(stats.groups['regression']!.borrowedBytes, 0);
  assert.equal(stats.groups['mainline']!.publishedBytes, 3 * A);

  // No transaction or trash leftovers after the committed operation.
  assert.deepEqual(listNames(dir, 'resize'), []);
  assert.deepEqual(listNames(dir, 'trash'), []);

  // New-write admission is judged with the NEW quota through the old handle:
  // regression holds r4,r5,r6 = 384 KiB == its new guarantee, so a 128 KiB
  // write is beyond the floor and may only reclaim its own coldest entry r4.
  await regression.put('r7', deriveArtifact('r7', A));
  assert.equal(await regression.has('r4'), false, 'coldest own entry under new quota reclaimed');
  assert.equal(await regression.has('r7'), true);
  assert.equal(await regression.has('r5'), true);
  assert.equal(await regression.has('r6'), true);
  const after = await regression.stats();
  assert.equal(after.groups['regression']!.publishedBytes, 3 * A);
  assert.equal(after.totalBudget, CONFIG1.totalBudget);
});

// ---------------------------------------------------------------------
// Scale-down failure
// ---------------------------------------------------------------------

test('scale-down failure is identifiable, keeps old quota and entries; leased coldest candidate skipped', async (t) => {
  const { dir, mainline, regression } = await seedTwoGroups(t);

  // Pin the coldest new-borrow entry r1 with an active read lease.
  const held = await regression.get('r1');
  assert.ok(held);

  const err = await mainline
    .reconfigure(CONFIG1)
    .then(() => null)
    .catch((e: unknown) => e);
  assert.ok(err instanceof QuotaResizeError, 'dedicated resize error');
  assert.ok(isOutOfSpace(err), 'recognizable through isOutOfSpace');
  assert.equal((err as { code: string }).code, 'E_CACHE_NOSPC', 'stable space error code');
  assert.equal((err as QuotaResizeError).requiredBytes, CONFIG0.totalBudget - CONFIG1.totalBudget);
  // New borrow range r1,r2,r3 = 384 KiB; r1 is leased -> only 256 KiB reclaimable.
  assert.equal((err as QuotaResizeError).reclaimableBytes, 2 * A);
  assert.equal((err as QuotaResizeError).oldConfig.totalBudget, CONFIG0.totalBudget);
  assert.equal((err as QuotaResizeError).newConfig.totalBudget, CONFIG1.totalBudget);

  // Old quota retained and NO published entry was removed.
  assert.deepEqual(readConfig(dir), { version: 1, ...CONFIG0 });
  const stats = await regression.stats();
  assert.equal(stats.totalBudget, CONFIG0.totalBudget);
  for (const k of ['m1', 'm2', 'm3', 'r1', 'r2', 'r3', 'r4', 'r5', 'r6']) {
    assert.equal(await mainline.has(k) || (await regression.has(k)), true, `${k} preserved`);
  }
  assert.deepEqual(listNames(dir, 'resize'), [], 'no transaction record after a planning failure');

  // The leased entry is still readable and intact. Compare the pinned
  // payload file directly so the verification does not refresh its LRU
  // access time (a verified read would make r1 hottest and shift the
  // post-lease borrow walk — the access-semantics tests cover that).
  assert.ok(fs.readFileSync(held.path).equals(deriveArtifact('r1', A)));
  await held.release();

  // Once the lease is gone the same adjustment succeeds; with access times
  // unchanged the coldest new-borrow prefix is exactly r1,r2,r3.
  const retry = await mainline.reconfigure(CONFIG1);
  assert.deepEqual(
    retry.reclaimed.map((e) => e.key),
    ['r1', 'r2', 'r3'],
  );
  assert.equal(await regression.has('r1'), false);
});

test('resize requirement counts pending-cleanup trash: insufficient candidates fail and preserve everything', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const cfg0 = { totalBudget: 512 * KiB, guarantees: { mainline: 256 * KiB, regression: 256 * KiB } };
  const cfg1 = { totalBudget: 384 * KiB, guarantees: { mainline: 192 * KiB, regression: 192 * KiB } };
  const mainline = await openCache({ dir, group: 'mainline', config: cfg0, now: clock.now });
  const regression = await openCache({ dir, group: 'regression', now: clock.now });
  t.after(async () => {
    await mainline.close();
    await regression.close();
  });

  await mainline.put('m1', deriveArtifact('m1', A));
  clock.tick();
  await mainline.put('m2', deriveArtifact('m2', A));
  clock.tick();
  await regression.put('r1', deriveArtifact('r1', A));
  clock.tick();
  await regression.put('r2', deriveArtifact('r2', A));

  // Simulate 256 KiB of already-reclaimed payloads waiting in trash/.
  fs.writeFileSync(path.join(dir, 'trash', 'pending-cleanup.bin'), Buffer.alloc(256 * KiB));

  const err = await mainline
    .reconfigure(cfg1)
    .then(() => null)
    .catch((e: unknown) => e);
  assert.ok(isOutOfSpace(err));
  const nose = err as QuotaResizeError;
  // used = 512 (objects) + 256 (trash) = 768; need 768 - 384 = 384.
  assert.equal(nose.requiredBytes, 384 * KiB);
  // New borrow range is m1 + r1 (128 each) -> only 256 KiB reclaimable.
  assert.equal(nose.reclaimableBytes, 2 * A);

  // Old quota, entries and the trash data all preserved.
  assert.deepEqual(readConfig(dir), { version: 1, ...cfg0 });
  assert.ok(fs.existsSync(path.join(dir, 'trash', 'pending-cleanup.bin')));
  for (const k of ['m1', 'm2', 'r1', 'r2']) assert.equal(await mainline.has(k) || await regression.has(k), true);

  // Clearing the pending-cleanup data (as recovery/normal unlink would)
  // makes the same shrink feasible using only the new borrow range.
  fs.rmSync(path.join(dir, 'trash', 'pending-cleanup.bin'));
  const ok = await mainline.reconfigure(cfg1);
  assert.deepEqual(ok.reclaimed.map((e) => e.key), ['m1'], 'coldest global candidate m1 covers the 128 KiB need');
  assert.equal(readConfig(dir).totalBudget, cfg1.totalBudget);
});

test('resize requirement counts in-flight write reservations; a reserved write still completes after success', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const cfg0 = { totalBudget: 512 * KiB, guarantees: { mainline: 256 * KiB, regression: 256 * KiB } };
  const cfg1 = { totalBudget: 384 * KiB, guarantees: { mainline: 192 * KiB, regression: 192 * KiB } };
  const mainline = await openCache({ dir, group: 'mainline', config: cfg0, now: clock.now });
  const regression = await openCache({ dir, group: 'regression', now: clock.now });
  t.after(async () => {
    await mainline.close();
    await regression.close();
  });

  await mainline.put('m1', deriveArtifact('m1', A));
  clock.tick();
  await mainline.put('m2', deriveArtifact('m2', A));
  clock.tick();
  await regression.put('r1', deriveArtifact('r1', A));
  clock.tick();
  await regression.put('r2', deriveArtifact('r2', A));

  // A 64 KiB gated write in regression has already been admitted: its
  // reservation (staging record) counts toward occupancy and it is paused
  // mid-transmission. Admission under the OLD quota reclaimed coldest r1.
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => (openGate = resolve));
  const payload = deriveArtifact('w1', 64 * KiB);
  const stream = Readable.from(
    (async function* () {
      yield payload;
      await gate;
    })(),
  );
  const putPromise = regression.put('w1', stream, { size: 64 * KiB });

  let stats = await mainline.stats();
  for (let i = 0; i < 100 && stats.groups['regression']!.stagingBytes === 0; i++) {
    await new Promise((r) => setTimeout(r, 5));
    stats = await mainline.stats();
  }
  assert.equal(stats.groups['regression']!.stagingBytes, 64 * KiB);
  assert.equal(await regression.has('r1'), false, 'old-quota admission reclaimed r1');

  // The successful shrink accounts for the 64 KiB reservation:
  // used = m1,m2,r2 (384) + staging 64 = 448; need 448-384 = 64; the new
  // mainline borrow range is [m1] (128), which covers it whole.
  const result = await mainline.reconfigure(cfg1);
  assert.equal(result.changed, true);
  assert.deepEqual(result.reclaimed.map((e) => e.key), ['m1']);

  // Every process now stats against the new quota, reservation included.
  stats = await regression.stats();
  assert.equal(stats.totalBudget, cfg1.totalBudget);
  assert.equal(stats.groups['regression']!.stagingBytes, 64 * KiB);
  assert.equal(stats.groups['mainline']!.publishedBytes, A, 'm2 survives in the new mainline floor');

  // The already-reserved write is allowed to finish under the new quota.
  openGate();
  const put = await putPromise;
  assert.equal(put.alreadyCached, false);
  assert.ok((await regression.getBuffer('w1'))!.equals(payload));
  const finalStats = await mainline.stats();
  assert.equal(finalStats.groups['regression']!.stagingBytes, 0);
  assert.equal(finalStats.totalBudget, cfg1.totalBudget);
});

test('a shrink whose reservation makes the requirement exceed the new borrow range fails without cancelling the write', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const cfg0 = { totalBudget: 512 * KiB, guarantees: { mainline: 256 * KiB, regression: 256 * KiB } };
  const cfgSmall = { totalBudget: 256 * KiB, guarantees: { mainline: 128 * KiB, regression: 128 * KiB } };
  const mainline = await openCache({ dir, group: 'mainline', config: cfg0, now: clock.now });
  const regression = await openCache({ dir, group: 'regression', now: clock.now });
  t.after(async () => {
    await mainline.close();
    await regression.close();
  });
  await mainline.put('m1', deriveArtifact('m1', A));
  clock.tick();
  await mainline.put('m2', deriveArtifact('m2', A));
  clock.tick();
  await regression.put('r1', deriveArtifact('r1', A));
  clock.tick();
  await regression.put('r2', deriveArtifact('r2', A));

  // 128 KiB reserved write; old-quota admission reclaims r1 (128).
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => (openGate = resolve));
  const payload = deriveArtifact('wbig', A);
  const putPromise = regression.put(
    'wbig',
    Readable.from(
      (async function* () {
        yield payload;
        await gate;
      })(),
    ),
    { size: A },
  );
  for (let i = 0; i < 100; i++) {
    const s = await mainline.stats();
    if (s.groups['regression']!.stagingBytes === A) break;
    await new Promise((r) => setTimeout(r, 5));
  }

  const err = await mainline.reconfigure(cfgSmall).then(() => null).catch((e) => e);
  assert.ok(isOutOfSpace(err));
  // used = m1,m2,r2 (384) + reservation 128 = 512; need 512-256 = 256;
  // new borrow range offers only m1 (128) -> insufficient.
  assert.equal((err as QuotaResizeError).requiredBytes, 256 * KiB);
  assert.equal((err as QuotaResizeError).reclaimableBytes, A);
  assert.deepEqual(readConfig(dir), { version: 1, ...cfg0 }, 'old quota kept');

  // The in-flight reservation is not cancelled and its write completes.
  openGate();
  await putPromise;
  assert.ok((await regression.getBuffer('wbig'))!.equals(payload));
  assert.equal(readConfig(dir).totalBudget, cfg0.totalBudget);
});

// ---------------------------------------------------------------------
// Cross-process switching with a long-lived original handle
// ---------------------------------------------------------------------

test('cross-process switch: a watcher process keeps its original handle and follows the new quota for stats and admission', async (t) => {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const mainline = await openCache({ dir, group: 'mainline', config: CONFIG0, now: clock.now });
  const regression = await openCache({ dir, group: 'regression', now: clock.now });
  t.after(async () => {
    await mainline.close();
    await regression.close();
  });
  for (let i = 1; i <= 3; i++) {
    await mainline.put(`m${i}`, deriveArtifact(`m${i}`, A));
    clock.tick();
  }
  for (let i = 1; i <= 6; i++) {
    await regression.put(`r${i}`, deriveArtifact(`r${i}`, A));
    clock.tick();
  }

  // Long-lived build-process handle opened BEFORE the adjustment.
  const watcher = fork(HELPER, ['watch', dir, 'regression'], {
    stdio: ['ignore', 'pipe', 'inherit', 'ipc'],
  });
  watcher.stdout!.on('data', () => {});
  t.after(() => {
    try {
      watcher.kill('SIGKILL');
    } catch {
      /* already gone */
    }
  });
  const ready = await waitForReady(watcher);
  assert.equal((ready.stats as CacheStats).totalBudget, CONFIG0.totalBudget, 'watcher opened with old quota');
  const call = ipcClient(watcher);

  // A DIFFERENT process performs the one-call online reconfigure.
  const adjuster = spawnCtl(['resize', dir, 'mainline', JSON.stringify(CONFIG1)]);
  const adjExit = await adjuster.exit;
  assert.equal(adjExit.code, 0, `adjuster should succeed: ${adjuster.output}`);
  const line = adjuster.output.split('\n').find((l) => l.startsWith('RESIZE_OK '));
  assert.ok(line, 'RESIZE_OK marker printed');
  const summary = JSON.parse(line!.slice('RESIZE_OK '.length));
  assert.deepEqual(summary.reclaimed, ['r1', 'r2', 'r3'], 'adjuster reclaimed the new borrow range');

  // The watcher's original handle now reports the new quota without reopen.
  const statsReply = await call('stats');
  const stats = statsReply.stats as CacheStats;
  assert.equal(stats.totalBudget, CONFIG1.totalBudget);
  assert.deepEqual(stats.guarantees, CONFIG1.guarantees);

  // New admission through the watcher's old handle uses the new rules.
  const putReply = await call('put', { key: 'r7', size: A });
  assert.equal(putReply.ok, true, `watcher put failed: ${JSON.stringify(putReply)}`);
  assert.equal(await regression.has('r4'), false, 'watcher admission reclaimed coldest own r4');
  assert.equal(await regression.has('r7'), true);
  assert.equal(await regression.has('r5'), true);

  // The test process's own pre-change handle refreshes too.
  const localStats = await regression.stats();
  assert.equal(localStats.totalBudget, CONFIG1.totalBudget);
  assert.equal(localStats.groups['regression']!.publishedBytes, 3 * A);

  await call('close').catch(() => undefined);
  await new Promise<void>((resolve) => watcher.once('exit', () => resolve()));
});

// ---------------------------------------------------------------------
// Interruption recovery (SIGKILL of the adjusting process)
// ---------------------------------------------------------------------

async function seedKillScenario(t: test.TestContext) {
  const dir = makeTempDir();
  t.after(() => cleanup(dir));
  const clock = makeClock();
  const mainline = await openCache({ dir, group: 'mainline', config: CONFIG0, now: clock.now });
  const regression = await openCache({ dir, group: 'regression', now: clock.now });

  // Mainline: m1..m3 (384 KiB) plus a real repository fixture (64 KiB).
  const alpha = fixtureBuffer('alpha-64k.bin');
  for (let i = 1; i <= 3; i++) {
    await mainline.put(`m${i}`, deriveArtifact(`m${i}`, A));
    clock.tick();
  }
  await mainline.put('fx-alpha', alpha); // 64 KiB, fits the 128 KiB idle headroom
  for (let i = 1; i <= 5; i++) {
    await regression.put(`r${i}`, deriveArtifact(`r${i}`, A));
    clock.tick();
  }
  await mainline.close();
  await regression.close();

  // Expected plan for CONFIG1 (768 = 384+384):
  //   timeline with makeClock(1_000_000) and a tick after each loop put:
  //   m1=1_000_000, m2=1_000_001, m3=1_000_002, fx-alpha=1_000_003,
  //   r1=1_000_003, r2=1_000_004.
  //   New borrow candidates globally coldest: m1, r1, r2;
  //   used 1088 KiB -> required 320 KiB -> all three whole entries (384 KiB).
  return {
    dir,
    alpha,
    victims: ['m1', 'r1', 'r2'] as const,
    lastAccess: { m1: 1_000_000, r1: 1_000_003, r2: 1_000_004 } as Record<string, number>,
  };
}

test('SIGKILL during resize before config commit rolls back to the complete old state', async (t) => {
  const scenario = await seedKillScenario(t);
  const { dir, alpha, victims, lastAccess } = scenario;

  const ctl = spawnCtl(['resize', dir, 'mainline', JSON.stringify(CONFIG1), 'reclaimed']);
  await ctl.waitFor('AT_PHASE reclaimed');
  await ctl.kill();

  // The next opener runs resize-transaction recovery (rollback) + recovery.
  const recovered = await openCache({ dir, group: 'mainline' });
  t.after(() => recovered.close());

  // Quota restored to the complete old configuration.
  const stats = await recovered.stats();
  assert.equal(stats.totalBudget, CONFIG0.totalBudget);
  assert.deepEqual(stats.guarantees, CONFIG0.guarantees);
  assert.equal(stats.usedBytes, (3 * A + alpha.length + 5 * A), 'all original occupancy restored');
  assert.equal(stats.trashBytes, 0);

  // Hit/metadata set restored exactly, including LRU last-access times.
  for (const key of victims) {
    const h = keyHashOf(key);
    const meta = JSON.parse(fs.readFileSync(path.join(dir, 'index', `${h}.json`), 'utf8'));
    assert.equal(meta.key, key);
    assert.equal(meta.lastAccess, lastAccess[key], `${key} lastAccess preserved by rollback`);
    assert.ok(fs.existsSync(path.join(dir, 'objects', h)), `${key} payload moved back`);
  }

  // Every entry (victims and healthy unrelated artifacts) is readable and
  // content-identical to the fixture-derived bytes / repository fixture.
  for (const key of ['m1', 'm2', 'm3', 'r1', 'r2', 'r3', 'r4', 'r5']) {
    assert.ok((await recovered.getBuffer(key))!.equals(deriveArtifact(key, A)), `${key} intact`);
  }
  assert.ok((await recovered.getBuffer('fx-alpha'))!.equals(alpha), 'repository fixture artifact survives');

  // Transaction and trash are clean; object/index counts match the old state.
  assert.deepEqual(listNames(dir, 'resize'), []);
  assert.deepEqual(listNames(dir, 'trash'), []);
  assert.equal(listNames(dir, 'objects').length, 9);
  assert.equal(listNames(dir, 'index').filter((n) => n.endsWith('.json')).length, 9);
});

test('SIGKILL after the new config commits completes the new state', async (t) => {
  const scenario = await seedKillScenario(t);
  const { dir, alpha } = scenario;

  const ctl = spawnCtl(['resize', dir, 'mainline', JSON.stringify(CONFIG1), 'committed']);
  await ctl.waitFor('AT_PHASE committed');
  await ctl.kill();

  const recovered = await openCache({ dir, group: 'mainline' });
  t.after(() => recovered.close());

  // Quota is the complete NEW configuration.
  const stats = await recovered.stats();
  assert.equal(stats.totalBudget, CONFIG1.totalBudget);
  assert.deepEqual(stats.guarantees, CONFIG1.guarantees);
  // Remaining: m2,m3 (256) + fx-alpha (64) + r3,r4,r5 (384) = 704 KiB.
  assert.equal(stats.usedBytes, 2 * A + alpha.length + 3 * A);
  assert.equal(stats.freeBytes, CONFIG1.totalBudget - stats.usedBytes);
  assert.equal(stats.trashBytes, 0);

  // Planned victims stay reclaimed; all healthy artifacts survive.
  for (const key of ['m1', 'r1', 'r2']) assert.equal(await recovered.has(key), false, `${key} reclaimed in committed state`);
  for (const key of ['m2', 'm3', 'r3', 'r4', 'r5']) {
    assert.ok((await recovered.getBuffer(key))!.equals(deriveArtifact(key, A)), `${key} intact`);
  }
  assert.ok((await recovered.getBuffer('fx-alpha'))!.equals(alpha), 'repository fixture survives');

  assert.deepEqual(listNames(dir, 'resize'), []);
  assert.deepEqual(listNames(dir, 'trash'), []);
  assert.equal(listNames(dir, 'objects').length, 6);
  assert.equal(listNames(dir, 'index').filter((n) => n.endsWith('.json')).length, 6);

  // The recovered new state accepts writes under the new quota.
  await recovered.put('m7', deriveArtifact('m7', A));
  assert.equal(await recovered.has('m2'), false, 'new-quota admission reclaims coldest own m2');
  assert.equal(await recovered.has('m7'), true);
});

test('SIGKILL at the prepared window leaves the complete old state untouched', async (t) => {
  const scenario = await seedKillScenario(t);
  const { dir, alpha } = scenario;

  const ctl = spawnCtl(['resize', dir, 'mainline', JSON.stringify(CONFIG1), 'prepared']);
  await ctl.waitFor('AT_PHASE prepared');
  await ctl.kill();

  const recovered = await openCache({ dir, group: 'mainline' });
  t.after(() => recovered.close());

  const stats = await recovered.stats();
  assert.equal(stats.totalBudget, CONFIG0.totalBudget);
  assert.equal(stats.usedBytes, 3 * A + alpha.length + 5 * A);
  for (const key of ['m1', 'm2', 'm3', 'r1', 'r2', 'r3', 'r4', 'r5', 'fx-alpha']) {
    assert.equal(await recovered.has(key), true, `${key} present after prepared-window kill`);
  }
  assert.deepEqual(listNames(dir, 'resize'), []);
  assert.deepEqual(listNames(dir, 'trash'), []);
});
