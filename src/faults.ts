import type { ReclaimRecord } from './reclaim.js';

/**
 * Test-only fault injection seams. Production callers never pass these;
 * every hook is optional and every injected failure is handled exactly
 * like the real I/O failure it simulates.
 */
export interface FaultHooks {
  /**
   * Invoked right after a reclaimed payload has been renamed into trash
   * but before its index entry is removed. A hook that exits the process
   * (SIGKILL simulation) reproduces the mid-reclaim crash window.
   */
  afterTrashRename?: (rec: ReclaimRecord) => Promise<void>;
  /**
   * Replaces the physical unlink of a trash payload. Throw to simulate a
   * failed deletion (the payload stays on disk and keeps consuming
   * budget); block forever to simulate a stuck deletion (other processes
   * must remain unaffected).
   */
  unlinkTrash?: (trashPath: string) => Promise<void>;
  /**
   * Replaces the unlink of a staging payload while aborting a failed
   * write. Throw to leave the payload behind; recovery must release the
   * reservation rather than let a failed write hold quota.
   */
  unlinkStaging?: (stagingPath: string) => Promise<void>;
}
