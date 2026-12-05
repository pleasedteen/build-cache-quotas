import fs from 'node:fs/promises';
import path from 'node:path';
import { LockTimeoutError } from './errors.js';
import { isProcessAlive, readJsonFile, rmrfQuiet, sleep, writeFileAtomic } from './fsutil.js';

interface LockOwner {
  pid: number;
  session: string;
  acquiredAt: number;
}

/**
 * A cache-wide mutex built on atomic `mkdir`. Critical sections are short
 * metadata updates only; payload bytes are written outside the lock so a
 * paused or slow writer never blocks readers or other writers.
 *
 * A lock is considered stale when its owner's process is dead, or when it
 * is older than `staleMs` (defence in depth; metadata sections take
 * milliseconds in normal operation).
 */
export class DirLock {
  constructor(
    private readonly lockDir: string,
    private readonly session: string,
    private readonly staleMs: number,
    private readonly timeoutMs: number,
  ) {}

  async withLock<T>(fn: () => Promise<T>): Promise<T> {
    await this.acquire();
    try {
      return await fn();
    } finally {
      await this.release();
    }
  }

  private async acquire(): Promise<void> {
    const deadline = Date.now() + this.timeoutMs;
    for (;;) {
      try {
        await fs.mkdir(this.lockDir);
        const owner: LockOwner = {
          pid: process.pid,
          session: this.session,
          acquiredAt: Date.now(),
        };
        await writeFileAtomic(path.join(this.lockDir, 'owner.json'), JSON.stringify(owner));
        return;
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'EEXIST') throw err;
        if (await this.isStale()) {
          await rmrfQuiet(this.lockDir);
          continue;
        }
        if (Date.now() > deadline) {
          throw new LockTimeoutError(
            `timed out after ${this.timeoutMs}ms waiting for cache lock ${this.lockDir}`,
          );
        }
        await sleep(15 + Math.floor(Math.random() * 30));
      }
    }
  }

  private async isStale(): Promise<boolean> {
    const owner = await readJsonFile<LockOwner>(path.join(this.lockDir, 'owner.json'));
    if (owner && !isProcessAlive(owner.pid)) return true;
    try {
      const st = await fs.stat(this.lockDir);
      if (Date.now() - st.mtimeMs > this.staleMs) return true;
    } catch {
      return true; // vanished
    }
    return false;
  }

  private async release(): Promise<void> {
    await rmrfQuiet(this.lockDir);
  }
}
