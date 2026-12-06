/**
 * Multi-process demo: two independent build teams (mainline incremental
 * builds and full regression builds) share one cache directory on one
 * machine. Run with: npm run demo
 *
 * The scenario walks through borrowing, guaranteed writes, cross-group
 * reclamation, read leases, out-of-space signalling, paused transmission,
 * crash recovery and online quota adjustment — each step printed and checked.
 */
import { fork, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { fmtBytes } from './artifact.js';

const KiB = 1024;
const A = 128 * KiB;
const CACHE_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../.demo-cache');
const CONFIG = {
  totalBudget: 1152 * KiB,
  guarantees: { mainline: 576 * KiB, regression: 576 * KiB },
};

let failures = 0;
function section(title: string): void {
  console.log(`\n=== ${title} ${'='.repeat(Math.max(0, 60 - title.length))}`);
}
function info(msg: string): void {
  console.log(`  ${msg}`);
}
function check(desc: string, cond: boolean): void {
  console.log(`  ${cond ? '✓' : '✗'} ${desc}`);
  if (!cond) failures += 1;
}

// ---------------------------------------------------------------------
// Minimal RPC layer over child_process IPC.

interface Reply {
  id: number;
  ok: boolean;
  code?: string;
  message?: string;
  [k: string]: unknown;
}

class Worker {
  private static seq = 0;
  private pending = new Map<number, { resolve: (v: Reply) => void; reject: (e: Error) => void }>();
  private progressWaiters: { key: string; resolve: (written: number) => void }[] = [];
  private exitPromise: Promise<number | null>;
  readonly label: string;

  private constructor(
    private child: ChildProcess,
    label: string,
  ) {
    this.label = label;
    this.exitPromise = new Promise((resolve) => child.once('exit', (code) => resolve(code)));
    child.on('message', (msg: Record<string, unknown>) => {
      if (msg['type'] === 'progress') {
        const key = msg['key'] as string;
        const written = msg['written'] as number;
        for (const w of [...this.progressWaiters]) {
          if (w.key === key) {
            this.progressWaiters.splice(this.progressWaiters.indexOf(w), 1);
            w.resolve(written);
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
      for (const [, p] of this.pending) p.reject(new Error(`worker ${label} exited`));
      this.pending.clear();
    });
  }

  static async start(dir: string, group: string, withConfig = false): Promise<Worker> {
    const workerPath = fileURLToPath(new URL('./worker.js', import.meta.url));
    const args = ['--dir', dir, '--group', group];
    if (withConfig) args.push('--config', JSON.stringify(CONFIG));
    const child = fork(workerPath, args, { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
    const worker = new Worker(child, group);
    await new Promise<void>((resolve, reject) => {
      const onMsg = (msg: Record<string, unknown>) => {
        if (msg['type'] === 'ready') {
          child.off('message', onMsg);
          resolve();
        }
      };
      child.on('message', onMsg);
      child.once('exit', () => reject(new Error(`worker ${group} exited before ready`)));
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
      const err = new Error(res.message ?? 'worker error') as Error & { code?: string };
      err.code = res.code;
      throw err;
    }
    return res;
  }

  /** Fire-and-forget call whose reply we expect never to see (killed mid-op). */
  callBackground(op: string, args: Record<string, unknown> = {}): void {
    const id = ++Worker.seq;
    this.pending.set(id, { resolve: () => {}, reject: () => {} });
    this.child.send({ id, op, ...args });
  }

  waitProgress(key: string): Promise<number> {
    return new Promise((resolve) => this.progressWaiters.push({ key, resolve }));
  }

  async kill(): Promise<void> {
    this.child.kill('SIGKILL');
    await this.exitPromise;
  }

  async stop(): Promise<void> {
    try {
      await this.call('close');
    } finally {
      this.child.kill('SIGTERM');
      await this.exitPromise;
    }
  }
}

async function put(w: Worker, key: string, size: number): Promise<void> {
  await w.call('put', { key, size });
  info(`[${w.label}] publish ${key} (${fmtBytes(size)})`);
}

async function get(w: Worker, key: string): Promise<boolean> {
  const res = await w.call('get', { key });
  const hit = res['hit'] === true;
  info(`[${w.label}] read ${key} -> ${hit ? 'HIT' : 'MISS'}`);
  return hit;
}

async function printStats(w: Worker): Promise<void> {
  const res = await w.call('stats');
  const s = res['stats'] as {
    freeBytes: number;
    groups: Record<string, { publishedBytes: number; stagingBytes: number; borrowedBytes: number }>;
  };
  for (const [g, st] of Object.entries(s.groups)) {
    info(
      `stats: ${g.padEnd(10)} published=${fmtBytes(st.publishedBytes).padEnd(8)} ` +
        `staging=${fmtBytes(st.stagingBytes).padEnd(8)} borrowed=${fmtBytes(st.borrowedBytes).padEnd(8)}`,
    );
  }
  info(`stats: free=${fmtBytes(s.freeBytes)}`);
}

// ---------------------------------------------------------------------

async function main(): Promise<void> {
  fs.rmSync(CACHE_DIR, { recursive: true, force: true });
  console.log(`demo cache dir: ${CACHE_DIR}`);
  console.log(`budget ${fmtBytes(CONFIG.totalBudget)} = mainline ${fmtBytes(CONFIG.guarantees.mainline)} + regression ${fmtBytes(CONFIG.guarantees.regression)}`);

  section('1. mainline publishes 3 artifacts (384 KiB), idles part of its guarantee');
  const mainline = await Worker.start(CACHE_DIR, 'mainline', true);
  for (const k of ['m1', 'm2', 'm3']) await put(mainline, k, A);
  await printStats(mainline);

  section('2. regression publishes 6 artifacts (768 KiB) and borrows idle space');
  const regression = await Worker.start(CACHE_DIR, 'regression');
  for (const k of ['r1', 'r2', 'r3', 'r4', 'r5', 'r6']) await put(regression, k, A);
  await printStats(regression);
  {
    const res = await regression.call('stats');
    const s = res['stats'] as { groups: Record<string, { borrowedBytes: number }> };
    check('regression borrowed 256 KiB (r1, r2) of mainline\'s idle guarantee',
      s.groups['regression']!.borrowedBytes === 2 * A);
  }

  section('3. read lease protects a borrowed entry from cross-group reclamation');
  await regression.call('hold', { key: 'r1' });
  info('[regression] holds an active read lease on r1 (coldest borrowed entry)');
  await put(mainline, 'm4', A); // guaranteed write: reclaims regression's borrowed entries
  check('r2 reclaimed by mainline\'s guaranteed write', !(await get(regression, 'r2')));
  check('r1 survived because of the lease', await get(regression, 'r1'));
  {
    const res = await regression.call('readHeld', { key: 'r1' });
    check('leased r1 content intact and digest-verified', res['intact'] === true);
  }
  await regression.call('release', { key: 'r1' });
  info('[regression] released r1');

  section('4. a write beyond the guarantee reclaims only its own group');
  await put(mainline, 'm5', A); // 512+128 > 576: not guaranteed
  check('mainline\'s own coldest entry m1 reclaimed', !(await get(mainline, 'm1')));
  check('regression\'s entries untouched', await get(regression, 'r3'));

  section('5. out-of-space is signalled to the caller, nothing is reclaimed');
  try {
    await regression.call('put', { key: 'huge', size: 900 * KiB });
    check('oversized write rejected', false);
  } catch (err) {
    const code = (err as Error & { code?: string }).code;
    info(`[regression] put huge (900 KiB) failed with ${code}`);
    check('caller can identify out-of-space (E_CACHE_NOSPC)', code === 'E_CACHE_NOSPC');
  }
  check('failed write reclaimed nothing: r1 still cached', await get(regression, 'r1'));

  section('6. a paused transmission blocks nobody; SIGKILL is recovered');
  regression.callBackground('slowput', { key: 'w1', size: 256 * KiB, chunkBytes: 4 * KiB, chunkMs: 8 });
  await regression.waitProgress('w1');
  info('[regression] slow write w1 (256 KiB) started, now pauses mid-transmission...');
  check('mainline can still read during the paused write', await get(mainline, 'm5'));
  await put(mainline, 'm6', 64 * KiB);
  check('mainline completed a write that fits the remaining space', await get(mainline, 'm6'));

  info('kill -9 the regression writer mid-transmission');
  await regression.kill();
  const recovered = await Worker.start(CACHE_DIR, 'regression');
  info('[regression] new process opened the cache (recovery runs on open)');
  {
    const res = await recovered.call('stats');
    const s = res['stats'] as { groups: Record<string, { stagingBytes: number }> };
    check('killed writer\'s staging reservation cleaned up',
      s.groups['regression']!.stagingBytes === 0);
  }
  check('interrupted write w1 never became visible', !(await get(recovered, 'w1')));
  check('published artifacts of the killed process survive', await get(recovered, 'r1'));
  check('other group\'s artifacts survive too', await get(recovered, 'm6'));

  section('7. online re-quota: one call shrinks total 1152 -> 768 KiB and both floors');
  // Current occupancy after recovery: mainline m3,m4,m5 (384) + m6 (64) = 448;
  // regression r1,r5,r6 = 384; total 832. New floors 320/448 sum to 768.
  const NEW_CONFIG = {
    totalBudget: 768 * KiB,
    guarantees: { mainline: 320 * KiB, regression: 448 * KiB },
  };
  let reconf: { reclaimed?: string[]; requiredBytes?: number } = {};
  try {
    const res = await recovered.call('reconfigure', { config: NEW_CONFIG });
    reconf = res as unknown as typeof reconf;
    info(`[regression] reconfigure OK; reclaimed from the new borrow range: ${(reconf.reclaimed ?? []).join(', ') || '(none)'}`);
  } catch (err) {
    const code = (err as Error & { code?: string }).code;
    check(`reconfigure succeeded (code=${code})`, false);
  }
  // Mainline's worker still holds the ORIGINAL handle from section 1 and was
  // never restarted; its next stats call reloads the persisted quota.
  const mlStats = await mainline.call('stats');
  const ms = mlStats['stats'] as {
    totalBudget: number;
    guarantees: Record<string, number>;
  };
  check('long-lived mainline handle switches to the new total budget', ms.totalBudget === NEW_CONFIG.totalBudget);
  check('long-lived mainline handle sees both new guarantees',
    ms.guarantees['mainline'] === NEW_CONFIG.guarantees.mainline &&
    ms.guarantees['regression'] === NEW_CONFIG.guarantees.regression);
  check('scale-down reclaimed only the coldest entry inside the new mainline borrow range (m3)',
    (reconf.reclaimed ?? []).join(',') === 'm3');
  check('reclaimed m3 is now a miss for the long-lived mainline worker', !(await get(mainline, 'm3')));
  // `has` does not refresh LRU access time, so m4 stays the coldest
  // unaccessed mainline entry for the admission check below.
  const m4Present = await mainline.call('has', { key: 'm4' });
  check('healthy unrelated artifact m4 survives the resize', m4Present['present'] === true);

  info('mainline publishes m7 (128 KiB) under the NEW quota: beyond its 320 KiB floor -> own coldest m4 reclaimed');
  await put(mainline, 'm7', A);
  check('new-quota admission reclaims mainline coldest m4', !(await get(mainline, 'm4')));
  check('m7 is visible through the original mainline handle', await get(mainline, 'm7'));
  await printStats(mainline);

  section('8. final state');
  await printStats(mainline);
  await printStats(recovered);

  await mainline.stop();
  await recovered.stop();

  console.log('');
  if (failures > 0) {
    console.log(`DEMO FAILED: ${failures} check(s) failed`);
    process.exit(1);
  }
  console.log('DEMO OK');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
