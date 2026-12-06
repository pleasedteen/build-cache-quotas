import assert from 'node:assert/strict';
import { fork, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { keyHashOf } from '../src/layout.js';
import type { CacheStats, PutResult, RecoveryReport } from '../src/index.js';
import { cleanup, fixtureBuffer, makeTempDir } from './util.js';

/**
 * Scale test: a cache directory that already holds 10,000 published
 * artifacts is shared by two alternating processes. Every stats() call
 * and every write (admission to publish) that reclaims at most two
 * entries must check at most 200 metadata records — directory
 * enumerations and catching up on the other process's changes included.
 * After one process is killed with SIGKILL, recovery may only inspect
 * unfinished operations, and stats / read hits / write admission must
 * reflect the recovered state.
 */

const HELPER = fileURLToPath(new URL('../testhelpers/perf-worker.js', import.meta.url));

const ENTRY = 112; // bytes per seeded artifact
const N = 10_000;
const HALF = N / 2;
const GUARANTEE = { mainline: 570_000, regression: 550_000 };
const TOTAL = GUARANTEE.mainline + GUARANTEE.regression; // 1_120_000
const BASE_TIME = 1_000_000;
const RECORD_BUDGET = 200;

// ---------------------------------------------------------------------
// Fixture-derived deterministic content (see test/util.ts deriveArtifact,
// but reading the fixture once for 10k derivations).

const FIXTURE_BASE = fixtureBuffer('gamma-128k.bin');

function content(seed: string, size: number): Buffer {
  const out: Buffer[] = [];
  let remaining = size;
  for (let i = 0; remaining > 0; i++) {
    const h = createHash('sha256');
    h.update(FIXTURE_BASE.subarray((i * 32) % FIXTURE_BASE.length, ((i * 32) % FIXTURE_BASE.length) + 32));
    h.update(seed, 'utf8');
    h.update(String(i), 'utf8');
    out.push(h.digest().subarray(0, Math.min(32, remaining)));
    remaining -= 32;
  }
  return Buffer.concat(out);
}

function sha256(buf: Buffer): string {
  return createHash('sha256').update(buf).digest('hex');
}

async function mapLimit<T>(items: T[], limit: number, fn: (item: T) => Promise<void>): Promise<void> {
  let next = 0;
  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) {
      const item = items[next++]!;
      await fn(item);
    }
  });
  await Promise.all(workers);
}

/** Write a 10k-entry cache directory directly (config + index + objects). */
async function seedCacheDir(dir: string): Promise<void> {
  fs.mkdirSync(path.join(dir, 'index'), { recursive: true });
  fs.mkdirSync(path.join(dir, 'objects'), { recursive: true });
  fs.writeFileSync(
    path.join(dir, 'config.json'),
    JSON.stringify({ version: 1, totalBudget: TOTAL, guarantees: GUARANTEE }),
  );
  const indices = Array.from({ length: N }, (_, i) => i);
  await mapLimit(indices, 512, async (i) => {
    const group = i < HALF ? 'mainline' : 'regression';
    const key = `${group === 'mainline' ? 'm' : 'r'}/${i}`;
    const data = content(key, ENTRY);
    const keyHash = keyHashOf(key);
    const meta = {
      key,
      keyHash,
      group,
      size: ENTRY,
      digest: sha256(data),
      createdAt: BASE_TIME + i,
      lastAccess: BASE_TIME + i,
    };
    await fs.promises.writeFile(path.join(dir, 'objects', keyHash), data);
    await fs.promises.writeFile(path.join(dir, 'index', `${keyHash}.json`), JSON.stringify(meta));
  });
}

// ---------------------------------------------------------------------
// Minimal IPC driver for the perf-worker child processes.

interface Probe {
  recordReads: number;
  dirListings: number;
  total: number;
}

interface Reply {
  id: number;
  ok: boolean;
  code?: string;
  message?: string;
  probe: Probe;
  [k: string]: unknown;
}

class Worker {
  private static seq = 0;
  private pending = new Map<number, { resolve: (v: Reply) => void; reject: (e: Error) => void }>();
  private progressWaiters: { key: string; resolve: () => void }[] = [];
  private exitPromise: Promise<number | null>;
  private exited = false;
  open!: { probe: Probe; recovery: RecoveryReport | null };

  private constructor(private child: ChildProcess) {
    this.exitPromise = new Promise((resolve) =>
      child.once('exit', (code) => {
        this.exited = true;
        resolve(code);
      }),
    );
    child.on('message', (msg: Record<string, unknown>) => {
      if (msg['type'] === 'progress') {
        for (const w of [...this.progressWaiters]) {
          if (w.key === msg['key']) {
            this.progressWaiters.splice(this.progressWaiters.indexOf(w), 1);
            w.resolve();
          }
        }
        return;
      }
      const reply = msg as Reply;
      const p = this.pending.get(reply.id);
      if (p) {
        this.pending.delete(reply.id);
        p.resolve(reply);
      }
    });
    child.once('exit', () => {
      for (const [, p] of this.pending) p.reject(new Error('worker exited'));
      this.pending.clear();
    });
  }

  static async start(dir: string, group: string): Promise<Worker> {
    const child = fork(HELPER, [dir, group], { stdio: ['ignore', 'inherit', 'pipe', 'ipc'] });
    let stderr = '';
    child.stderr!.on('data', (c: Buffer) => (stderr += c.toString()));
    const worker = new Worker(child);
    await new Promise<void>((resolve, reject) => {
      const onMsg = (msg: Record<string, unknown>) => {
        if (msg['type'] === 'ready') {
          child.off('message', onMsg);
          worker.open = msg['open'] as Worker['open'];
          resolve();
        }
      };
      child.on('message', onMsg);
      child.once('exit', (code) =>
        reject(new Error(`worker ${group} exited (${code}) before ready: ${stderr}`)),
      );
    });
    return worker;
  }

  async call(op: string, args: Record<string, unknown> = {}): Promise<Reply> {
    const id = ++Worker.seq;
    const reply = new Promise<Reply>((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
    });
    this.child.send({ id, op, ...args });
    const res = await reply;
    if (!res.ok) {
      const err = new Error(res.message ?? 'worker error') as Error & { code?: string; probe?: Probe };
      err.code = res.code;
      err.probe = res.probe;
      throw err;
    }
    return res;
  }

  callBackground(op: string, args: Record<string, unknown> = {}): void {
    const id = ++Worker.seq;
    this.pending.set(id, { resolve: () => {}, reject: () => {} });
    this.child.send({ id, op, ...args });
  }

  waitProgress(key: string): Promise<void> {
    return new Promise((resolve) => this.progressWaiters.push({ key, resolve }));
  }

  async kill(): Promise<void> {
    if (this.exited) return;
    this.child.kill('SIGKILL');
    await this.exitPromise;
  }

  async stop(): Promise<void> {
    if (this.exited) return;
    try {
      await this.call('close');
    } catch {
      /* already gone */
    }
    if (!this.exited) this.child.kill('SIGTERM');
    await this.exitPromise;
  }
}

// ---------------------------------------------------------------------

test('10k entries, two alternating processes: bounded metadata checks per stats()/write, exact stats, SIGKILL recovery', async (t) => {
  const dir = makeTempDir();
  const workers: Worker[] = [];
  t.after(async () => {
    for (const w of workers) await w.stop().catch(() => {});
    cleanup(dir);
  });

  const t0 = Date.now();
  await seedCacheDir(dir);
  console.log(`[scale] seeded ${N} artifacts (${ENTRY} B each) in ${Date.now() - t0} ms`);

  // ---- measurement log -------------------------------------------------
  const measurements: { label: string; probe: Probe }[] = [];
  function record(label: string, probe: Probe): void {
    measurements.push({ label, probe });
    console.log(
      `[scale] ${label}: ${probe.total} metadata checks ` +
        `(records=${probe.recordReads}, listings=${probe.dirListings})`,
    );
  }

  // ---- oracle: cold->hot key order per group, byte/count accounting ----
  const rCold: string[] = [];
  const mCold: string[] = [];
  for (let i = 0; i < N; i++) (i < HALF ? mCold : rCold).push(i < HALF ? `m/${i}` : `r/${i}`);
  const leased = new Set<string>();
  const bytes = { mainline: HALF * ENTRY, regression: HALF * ENTRY };
  const counts = { mainline: HALF, regression: HALF };
  let staging = 0;

  const freeBytes = () => TOTAL - (bytes.mainline + bytes.regression + staging);
  const regBorrowedCount = () =>
    Math.max(0, Math.ceil((bytes.regression - GUARANTEE.regression) / ENTRY));

  function expectGuaranteedReclaim(size: number): string[] {
    // A guaranteed mainline write reclaims the other group's *borrowed*
    // entries, coldest first, skipping leased ones.
    const need = size - freeBytes();
    const out: string[] = [];
    if (need <= 0) return out;
    let freed = 0;
    for (const k of rCold.slice(0, regBorrowedCount())) {
      if (freed >= need) break;
      if (leased.has(k)) continue;
      out.push(k);
      freed += ENTRY;
    }
    return out;
  }

  function expectOwnReclaim(size: number): string[] {
    const need = size - freeBytes();
    const out: string[] = [];
    if (need <= 0) return out;
    let freed = 0;
    for (const k of rCold) {
      if (freed >= need) break;
      if (leased.has(k)) continue;
      out.push(k);
      freed += ENTRY;
    }
    return out;
  }

  function applyReclaim(reclaimed: { key: string; size: number }[]): void {
    for (const r of reclaimed) {
      let found = false;
      for (const [list, g] of [
        [rCold, 'regression'],
        [mCold, 'mainline'],
      ] as const) {
        const i = list.indexOf(r.key);
        if (i >= 0) {
          list.splice(i, 1);
          bytes[g] -= r.size;
          counts[g] -= 1;
          found = true;
          break;
        }
      }
      if (!found) assert.fail(`reclaimed key ${r.key} not tracked by the oracle`);
    }
  }

  function applyPublish(group: 'mainline' | 'regression', key: string, size: number): void {
    (group === 'mainline' ? mCold : rCold).push(key);
    bytes[group] += size;
    counts[group] += 1;
  }

  function applyAccess(key: string): void {
    for (const list of [rCold, mCold]) {
      const i = list.indexOf(key);
      if (i >= 0) {
        list.splice(i, 1);
        list.push(key);
        return;
      }
    }
  }

  // ---- scripted operations ---------------------------------------------

  async function expectStats(w: Worker, label: string): Promise<void> {
    const res = await w.call('stats');
    record(label, res.probe);
    const s = res.stats as CacheStats;
    assert.equal(s.groups['mainline']!.publishedBytes, bytes.mainline, `${label}: mainline bytes`);
    assert.equal(s.groups['mainline']!.publishedCount, counts.mainline, `${label}: mainline count`);
    assert.equal(s.groups['mainline']!.borrowedCount, 0, `${label}: mainline borrowed`);
    assert.equal(s.groups['regression']!.publishedBytes, bytes.regression, `${label}: regression bytes`);
    assert.equal(s.groups['regression']!.publishedCount, counts.regression, `${label}: regression count`);
    assert.equal(s.groups['regression']!.borrowedCount, regBorrowedCount(), `${label}: borrowed count`);
    assert.equal(s.groups['regression']!.borrowedBytes, regBorrowedCount() * ENTRY, `${label}: borrowed bytes`);
    assert.equal(s.groups['regression']!.stagingBytes, staging, `${label}: staging bytes`);
    assert.equal(s.freeBytes, freeBytes(), `${label}: free bytes`);
    assert.equal(s.usedBytes, TOTAL - freeBytes(), `${label}: used bytes`);
  }

  async function expectPut(
    w: Worker,
    group: 'mainline' | 'regression',
    key: string,
    size: number,
    expectedReclaimed: string[],
    label: string,
  ): Promise<void> {
    const res = await w.call('put', { key, size });
    const result = res.result as PutResult;
    record(`${label} -> reclaimed [${result.reclaimed.map((r) => r.key).join(', ')}]`, res.probe);
    assert.equal(result.alreadyCached, false);
    assert.deepEqual(
      result.reclaimed.map((r) => r.key),
      expectedReclaimed,
      `${label}: reclaimed keys`,
    );
    applyReclaim(result.reclaimed);
    applyPublish(group, key, size);
  }

  async function expectGet(w: Worker, key: string, label: string): Promise<void> {
    const res = await w.call('get', { key });
    record(label, res.probe);
    assert.equal(res.hit, true, `${label}: read hit`);
    applyAccess(key);
  }

  // ---- open the two alternating processes -------------------------------

  const A = await Worker.start(dir, 'mainline'); // first open: one-time scan builds the snapshot
  workers.push(A);
  console.log(
    `[scale] first open (one-time index scan + snapshot): ${A.open.probe.total} metadata checks ` +
      `(records=${A.open.probe.recordReads}, listings=${A.open.probe.dirListings}); ` +
      `recovery reclaimed ${A.open.recovery!.reclaimedSessions.length} sessions`,
  );
  const B = await Worker.start(dir, 'regression'); // opens from the snapshot
  workers.push(B);
  record('B.open (snapshot + journal tail + recovery)', B.open.probe);

  // ---- baseline stats, alternating --------------------------------------
  await expectStats(A, 'A.stats #1 (10k entries)');
  await expectStats(B, 'B.stats #1 (10k entries)');

  // ---- read hits ---------------------------------------------------------
  await expectGet(A, 'm/0', 'A.get(m/0) verified hit');
  await expectGet(B, 'r/9999', 'B.get(r/9999) verified hit');

  // ---- guaranteed write reclaims the other group's borrowed entries ------
  await expectPut(A, 'mainline', 'm/new1', ENTRY, expectGuaranteedReclaim(ENTRY), 'A.put(m/new1, 112B) guaranteed');
  await expectStats(B, 'B.stats after cross-group reclaim');

  // ---- a read lease pins a borrowed entry across processes ----------------
  {
    const held = await B.call('hold', { key: 'r/5001' });
    record('B.hold(r/5001)', held.probe);
    assert.equal(held.held, true);
    leased.add('r/5001');

    await expectPut(A, 'mainline', 'm/new2', ENTRY, expectGuaranteedReclaim(ENTRY), 'A.put(m/new2, 112B) skips leased r/5001');

    const rel = await B.call('releaseHeld');
    record('B.releaseHeld', rel.probe);
    leased.delete('r/5001');

    // The release must be visible to the other process: r/5001 goes now.
    await expectPut(A, 'mainline', 'm/new3', ENTRY, expectGuaranteedReclaim(ENTRY), 'A.put(m/new3, 112B) takes released r/5001');
  }

  // ---- a write beyond the guarantee reclaims exactly two of its own ------
  await expectPut(B, 'regression', 'r/new1', 200, expectOwnReclaim(200), 'B.put(r/new1, 200B) own group, 2 reclaims');
  await expectStats(A, 'A.stats after own-group reclaim');

  // ---- out of space: identifiable, reclaims nothing -----------------------
  {
    const err = await B.call('put', { key: 'r/huge', size: 900_000 }).then(
      () => null,
      (e: Error & { code?: string; probe?: Probe }) => e,
    );
    assert.ok(err, 'expected the oversized write to fail');
    record(`B.put(r/huge, 900KiB) -> ${err.code}`, err.probe!);
    assert.equal(err.code, 'E_CACHE_NOSPC');
    const stillThere = await B.call('has', { key: rCold[0]! });
    record(`B.has(${rCold[0]!})`, stillThere.probe);
    assert.equal(stillThere.present, true, 'failed write reclaimed nothing');
  }

  // ---- a bigger guaranteed write (9 reclaims) stays bounded too -----------
  await expectPut(A, 'mainline', 'm/big', 1000, expectGuaranteedReclaim(1000), 'A.put(m/big, 1000B) guaranteed, 9 reclaims');
  await expectStats(B, 'B.stats after 9-entry reclaim');

  // ---- SIGKILL mid-write: recovery checks only unfinished operations -----
  {
    const held = await B.call('hold', { key: 'r/5014' });
    record('B.hold(r/5014)', held.probe);
    assert.equal(held.held, true);
    leased.add('r/5014');

    B.callBackground('slowput', { key: 'r/slow', size: 32, chunkBytes: 16, chunkDelayMs: 25 });
    await B.waitProgress('r/slow');
    staging = 32; // admitted reservation now counts toward the budget
    await expectStats(A, 'A.stats sees killed-to-be write reservation');

    await B.kill();
    console.log('[scale] SIGKILL sent to regression worker mid-write (lease held, write admitted)');

    const C = await Worker.start(dir, 'regression');
    workers.push(C);
    record('C.open (snapshot + journal tail + recovery)', C.open.probe);
    const rec = C.open.recovery!;
    const checkedTotal =
      rec.checked.sessions + rec.checked.stagingRecords + rec.checked.leaseRecords + rec.checked.listings;
    console.log(
      `[scale] recovery: reclaimedSessions=${rec.reclaimedSessions.length}, ` +
        `stagingRemoved=${rec.stagingRemoved.length}, leasesRemoved=${rec.leasesRemoved.length}, ` +
        `trashEmptied=${rec.trashEmptied}; checked: sessions=${rec.checked.sessions}, ` +
        `stagingRecords=${rec.checked.stagingRecords}, leaseRecords=${rec.checked.leaseRecords}, ` +
        `listings=${rec.checked.listings} (total ${checkedTotal})`,
    );
    assert.equal(rec.reclaimedSessions.length, 1, 'exactly the killed session reclaimed');
    assert.equal(rec.stagingRemoved.length, 1, 'interrupted write reservation cleaned');
    assert.equal(rec.leasesRemoved.length, 1, 'killed process lease cleaned');
    assert.ok(checkedTotal <= RECORD_BUDGET, 'recovery checked only unfinished operations');

    // Stats, read hits and write admission now reflect the recovered state.
    staging = 0;
    leased.delete('r/5014');
    await expectStats(C, 'C.stats (post-recovery)');
    const invisible = await C.call('has', { key: 'r/slow' });
    record('C.has(r/slow)', invisible.probe);
    assert.equal(invisible.present, false, 'interrupted write never became visible');
    await expectGet(C, 'r/9999', 'C.get(r/9999) post-recovery hit');
    await expectPut(C, 'regression', 'r/after', ENTRY, expectOwnReclaim(ENTRY), 'C.put(r/after, 112B) reclaims lease-released r/5014');
    await expectStats(A, 'A.stats (converged to recovered state)');
  }

  // ---- verdict ------------------------------------------------------------
  const closes = await Promise.all([A.call('close'), ...workers.slice(2).map((w) => w.call('close'))]);
  for (let i = 0; i < closes.length; i++) record(`close #${i + 1}`, closes[i]!.probe);

  const max = Math.max(...measurements.map((m) => m.probe.total));
  const worst = measurements.filter((m) => m.probe.total === max).map((m) => m.label);
  console.log(
    `[scale] ${measurements.length} measured operations; max metadata checks per op: ${max} ` +
      `(budget ${RECORD_BUDGET}); worst: ${worst.join(', ')}`,
  );
  assert.ok(
    max <= RECORD_BUDGET,
    `every stats() and every write checked at most ${RECORD_BUDGET} metadata records (max was ${max})`,
  );
});
