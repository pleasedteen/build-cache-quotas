/**
 * Process helpers for the lock / session-admission tests. Not a test file
 * itself. Compiled to build/testhelpers and forked by the test runner.
 *
 * Modes:
 *   lockhold <dir> <staleMs> <timeoutMs>
 *       Acquire the DirLock at <dir>/lock and stay inside the critical
 *       section (printing LOCKED) until the parent SIGSTOPs/SIGKILLs it.
 *       Its owner.json records a real pid + process start incarnation.
 *   locktry <dir> <staleMs> <timeoutMs> [holdMs]
 *       Attempt one acquisition. Prints ACQUIRED on entry, then RELEASED
 *       after the lock has been released; on timeout prints
 *       `TIMEOUT E_CACHE_LOCKED`. Exits 0 in both cases.
 *   lockchurn <dir> <staleMs> <timeoutMs> <rounds> <holdMs>
 *       Repeatedly acquire/release the lock, printing `ROUND i` per
 *       critical section and `DONE` at the end. Used for contention and
 *       single-holder invariant checks.
 *   idle
 *       Print `IDLE_PID <pid>` and stay alive without opening the cache;
 *       used as the live decoy that inherits a recycled pid number.
 */
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { DirLock } from '../src/lock.js';
import { sleep } from '../src/fsutil.js';

function keepAlive(): void {
  setInterval(() => {}, 1_000);
}

async function main(): Promise<void> {
  const [mode, dir, staleArg, timeoutArg, extraArg, extraArg2] = process.argv.slice(2);
  const staleMs = Number(staleArg ?? 30_000);
  const timeoutMs = Number(timeoutArg ?? 15_000);

  if (mode === 'idle') {
    console.log(`IDLE_PID ${process.pid}`);
    keepAlive();
    return;
  }

  if (!mode || !dir) {
    console.error('usage: session-cases <lockhold|locktry|lockchurn> <dir> ...');
    process.exit(2);
  }
  const lockDir = path.join(dir, 'lock');

  if (mode === 'lockhold') {
    const lock = new DirLock(lockDir, `lockhold-${process.pid}-${randomUUID().slice(0, 8)}`, staleMs, timeoutMs);
    keepAlive();
    await lock.withLock(async () => {
      console.log('LOCKED');
      // Remain inside the critical section until killed; a SIGSTOP freezes
      // us here with the lock still owned.
      await new Promise<void>(() => {});
    });
    return;
  }

  if (mode === 'locktry') {
    const holdMs = Number(extraArg ?? 200);
    const lock = new DirLock(lockDir, `locktry-${process.pid}-${randomUUID().slice(0, 8)}`, staleMs, timeoutMs);
    try {
      await lock.withLock(async () => {
        console.log('ACQUIRED');
        await sleep(holdMs);
      });
      console.log('RELEASED');
    } catch (err) {
      console.log(`TIMEOUT ${(err as { code?: string }).code ?? 'E_UNKNOWN'}`);
    }
    return;
  }

  if (mode === 'lockchurn') {
    const rounds = Number(extraArg ?? 6);
    const holdMs = Number(extraArg2 ?? 5);
    const lock = new DirLock(lockDir, `lockchurn-${process.pid}-${randomUUID().slice(0, 8)}`, staleMs, timeoutMs);
    for (let i = 0; i < rounds; i++) {
      await lock.withLock(async () => {
        console.log(`ROUND ${i}`);
        await sleep(holdMs);
      });
    }
    console.log('DONE');
    return;
  }

  console.error(`unknown mode ${mode}`);
  process.exit(2);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
