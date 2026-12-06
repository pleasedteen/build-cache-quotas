import fs from 'node:fs/promises';
import type { FaultHooks } from './faults.js';

const DEFAULT_ATTEMPT_TIMEOUT_MS = 1_000;

/**
 * Best-effort, detached reaper for trash payloads whose physical unlink
 * failed or is taking long.
 *
 * Reclamation metadata (journal, index, rename) commits synchronously
 * under the cache lock; only the final `unlink` is best-effort. This
 * reaper owns those unlinks so that:
 *  - a stuck or slow unlink never blocks a read, a write admission or
 *    another process (the reaper runs detached from every request);
 *  - a transient or wedged deletion is retried until it succeeds, so the
 *    payload's bytes return to the budget without requiring a reopen;
 *  - until the unlink actually succeeds the payload stays on disk and
 *    keeps being billed as trash (never silently forgiven).
 *
 * Each attempt is bounded by a timeout so an unlink that hangs forever
 * cannot wedge the retry loop.
 */
export class TrashReaper {
  private readonly pending = new Set<string>();
  private sweeping = false;
  private closed = false;

  constructor(
    private readonly faults?: FaultHooks,
    private readonly retryDelayMs = 100,
    private readonly attemptTimeoutMs = DEFAULT_ATTEMPT_TIMEOUT_MS,
  ) {}

  /** Hand payloads to the reaper; never throws and never blocks. */
  enqueue(payloads: string[]): void {
    if (this.closed) return;
    let added = false;
    for (const p of payloads) {
      if (!this.pending.has(p)) {
        this.pending.add(p);
        added = true;
      }
    }
    if (added && !this.sweeping) {
      this.sweeping = true;
      void this.run();
    }
  }

  /** Stop retrying. Payloads left behind are reclaimed by a later reopen. */
  close(): void {
    this.closed = true;
    this.pending.clear();
  }

  private async run(): Promise<void> {
    try {
      // Retry until every queued payload is gone or the handle closes.
      // Backoff grows gently so a persistently stuck unlink does not spin,
      // while recovery still lands within a fraction of a second.
      let delay = this.retryDelayMs;
      while (!this.closed && this.pending.size > 0) {
        let madeProgress = false;
        for (const p of [...this.pending]) {
          if (this.closed) return;
          const ok = await this.attemptOnce(p);
          if (ok) {
            this.pending.delete(p);
            madeProgress = true;
          }
          // A failed/timed-out attempt leaves the payload queued for retry.
        }
        if (madeProgress) delay = this.retryDelayMs;
        if (this.pending.size > 0 && !this.closed) {
          await this.delay(delay);
          delay = Math.min(delay * 2, 2_000);
        }
      }
    } finally {
      this.sweeping = false;
      // Anything still queued (handle closed mid-retry) stays on disk and
      // is picked up by the next sweep on reopen or write admission.
    }
  }

  /** Returns true when the payload is gone (deleted, or already absent). */
  private async attemptOnce(p: string): Promise<boolean> {
    let timer: NodeJS.Timeout | undefined;
    try {
      const work: Promise<void> = this.faults?.unlinkTrash
        ? this.faults.unlinkTrash(p)
        : fs.unlink(p);
      const timeout = new Promise<'timeout'>((resolve) => {
        timer = setTimeout(() => resolve('timeout'), this.attemptTimeoutMs);
      });
      const outcome = await Promise.race([work.then(() => 'done' as const), timeout]);
      if (outcome === 'timeout') return false; // still stuck; retry later
      return true;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return true; // already gone
      return false; // transient failure: retry
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  private delay(ms: number): Promise<void> {
    return new Promise((r) => setTimeout(r, ms));
  }
}
