import { randomUUID } from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { LockTimeoutError } from './errors.js';
import { readJsonFile, rmrfQuiet, sleep, writeFileAtomic } from './fsutil.js';
import { isSameProcess, processStartTime } from './process.js';

interface LockOwner {
  pid: number;
  /** Process incarnation (Linux starttime); lets recycled pids be detected. */
  pidStart: number | null;
  /** Cache session of the holder. */
  session: string;
  /** Unique id of this particular acquisition; gates safe release/takeover. */
  token: string;
  acquiredAt: number;
}

/**
 * A cache-wide mutex built on atomic `mkdir`. Critical sections are short
 * metadata updates only; payload bytes are written outside the lock so a
 * paused or slow writer never blocks readers or other writers.
 *
 * Ownership is decided by the owner process incarnation, not by lock age:
 * a holder that is alive (even SIGSTOPped for longer than `staleMs`) keeps
 * the mutex. A lock is breakable only when its owner record names a dead or
 * pid-reused incarnation, or when no owner record is present and the
 * directory has aged past `staleMs` (last-resort defence for a crash between
 * `mkdir` and writing `owner.json`). A missing/vanished owner record during
 * the publication or clean-release window makes a waiter keep polling; it
 * must never rename or remove a path that a live contender has recreated.
 *
 * Takeover moves a stale lock directory aside atomically before the next
 * `mkdir`, and release only removes a lock whose `owner.json` still carries
 * this acquisition's token, so a successor's lock can never be deleted by a
 * stale previous holder. At every instant there is at most one holder.
 */
export class DirLock {
  constructor(
    private readonly lockDir: string,
    private readonly session: string,
    private readonly staleMs: number,
    private readonly timeoutMs: number,
  ) {}

  async withLock<T>(fn: () => Promise<T>): Promise<T> {
    const token = await this.acquire();
    try {
      return await fn();
    } finally {
      await this.release(token);
    }
  }

  private ownerPath(): string {
    return path.join(this.lockDir, 'owner.json');
  }

  private async acquire(): Promise<string> {
    const deadline = Date.now() + this.timeoutMs;
    for (;;) {
      const token = randomUUID();
      try {
        await fs.mkdir(this.lockDir);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'EEXIST') throw err;
        if (await this.isBreakable()) {
          await this.takeOver(token);
          continue;
        }
        if (Date.now() > deadline) {
          throw new LockTimeoutError(
            `timed out after ${this.timeoutMs}ms waiting for cache lock ${this.lockDir}`,
          );
        }
        await sleep(15 + Math.floor(Math.random() * 30));
        continue;
      }

      // We created the lock directory exclusively; publish ownership.
      const owner: LockOwner = {
        pid: process.pid,
        pidStart: processStartTime(process.pid),
        session: this.session,
        token,
        acquiredAt: Date.now(),
      };
      try {
        await writeFileAtomic(this.ownerPath(), JSON.stringify(owner));
      } catch (err) {
        // Our fresh directory never had a valid owner record yet; no other
        // party can have taken it (its owner-less age is fresh), so cleaning
        // the directory we just created is safe.
        await rmrfQuiet(this.lockDir);
        throw err;
      }
      return token;
    }
  }

  /**
   * Whether the existing lock may be taken over. A present owner record is
   * decisive: a live owner incarnation — including a stopped/paused process
   * — never makes the lock breakable, no matter how old the directory is.
   */
  private async isBreakable(): Promise<boolean> {
    const owner = await readJsonFile<LockOwner>(this.ownerPath());
    if (owner) {
      return !isSameProcess(owner.pid, owner.pidStart ?? null);
    }
    // No owner record: transient state during atomic owner publication or a
    // clean recursive release. If the path itself vanished mid-check, the
    // acquire loop's next mkdir claims the free path — wait rather than
    // break, because another live contender may already have recreated it.
    try {
      const st = await fs.stat(this.lockDir);
      return Date.now() - st.mtimeMs > this.staleMs;
    } catch {
      return false;
    }
  }

  /**
   * Claim a lock whose owner is gone. Rename the stale directory to a
   * unique sibling first: the lock path becomes free atomically and the
   * following `mkdir` has a single winner among competing waiters. The
   * moved-aside directory belongs to the dead owner and is discarded.
   */
  private async takeOver(token: string): Promise<void> {
    const movedDir = `${this.lockDir}.stale-${token}`;
    try {
      await fs.rename(this.lockDir, movedDir);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return; // a contender already moved it
      throw err;
    }
    await rmrfQuiet(movedDir);
  }

  /**
   * Release this acquisition. Only remove the lock directory when its owner
   * record still names our token; if takeover has already produced a newer
   * holder, leave that holder's lock alone.
   */
  private async release(token: string): Promise<void> {
    let owner: LockOwner | null = null;
    try {
      owner = JSON.parse(await fs.readFile(this.ownerPath(), 'utf8')) as LockOwner;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return; // already released/taken over
      // Unreadable/corrupt record: fall through to the guarded removal.
      owner = null;
    }
    if (!owner || owner.token === token) {
      await rmrfQuiet(this.lockDir);
    }
  }
}
