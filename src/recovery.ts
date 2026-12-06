import path from 'node:path';
import {
  isProcessAlive,
  listDir,
  pathExists,
  readJsonFile,
  rmrfQuiet,
  unlinkQuiet,
} from './fsutil.js';
import { CacheLayout } from './layout.js';
import { SessionRecord, StagingRecord } from './policy.js';
import { reconcileReclaims, repairDanglingIndexes } from './reclaim.js';

export interface RecoveryReport {
  /** Session ids whose dead-process leftovers were reclaimed. */
  reclaimedSessions: string[];
  /** Trash payloads that still need a physical unlink (done lock-free). */
  pendingUnlink: string[];
  /** keyHashes whose dangling index entries were repaired. */
  repairedIndexes: string[];
}

/**
 * Crash recovery. Runs while holding the cache lock, typically right after
 * opening the cache.
 *
 * Only unfinished operations are inspected: the session registry, the
 * write-intent records and read leases of *dead* processes, the reclaim
 * journals and the trash directory. Published entries without an
 * in-flight reclamation are never scanned or touched, so intact
 * published artifacts always survive and repeated recoveries never
 * disturb unrelated entries.
 *
 * Metadata reconciliation happens under the lock. Trash payloads that
 * still need a physical unlink are returned in `pendingUnlink`: the
 * caller hands them to the detached TrashReaper after releasing the lock,
 * so a stuck unlink cannot block other processes' metadata operations.
 */
export async function recover(layout: CacheLayout): Promise<RecoveryReport> {
  const reclaimed: string[] = [];

  for (const name of await listDir(layout.sessionsDir)) {
    if (!name.endsWith('.json')) continue;
    const sessionId = name.slice(0, -'.json'.length);
    const rec = await readJsonFile<SessionRecord>(path.join(layout.sessionsDir, name));
    if (rec && isProcessAlive(rec.pid)) continue; // live process, leave it alone

    await cleanupSession(layout, sessionId);
    await unlinkQuiet(path.join(layout.sessionsDir, name));
    reclaimed.push(sessionId);
  }

  // Finish reclamations interrupted by a crash or a failed deletion.
  const reclaim = await reconcileReclaims(layout);
  // Defence in depth: an index whose payload is gone is a phantom entry
  // (would pass has() but fail get()); take it offline.
  const dangling = await repairDanglingIndexes(layout);
  for (const h of dangling) {
    if (!reclaim.repairedIndexes.includes(h)) reclaim.repairedIndexes.push(h);
  }

  return {
    reclaimedSessions: reclaimed,
    pendingUnlink: reclaim.pendingUnlink,
    repairedIndexes: reclaim.repairedIndexes,
  };
}

/**
 * Remove everything a (dead or closing) session may have left behind:
 * read leases, in-flight write payloads, and write-intent records. A
 * write whose entry already reached the index committed successfully, so
 * only its record is dropped — the published object is kept.
 *
 * Every unlink is best-effort: a failed cleanup must not prevent the
 * session (and its reservation) from being reclaimed. Payloads that
 * survive a failed unlink are reconciled on the next recovery and, being
 * uncommitted staging, never become phantom published entries.
 */
export async function cleanupSession(layout: CacheLayout, sessionId: string): Promise<void> {
  const stagingDir = path.join(layout.stagingDir, sessionId);
  for (const name of await listDir(stagingDir)) {
    if (!name.endsWith('.json')) continue;
    const rec = await readJsonFile<StagingRecord>(path.join(stagingDir, name));
    if (rec) {
      const committed = await pathExists(path.join(layout.indexDir, `${rec.keyHash}.json`));
      if (!committed) {
        // The write never committed: drop its staged payload and any
        // object renamed into place by a commit that crashed midway.
        await unlinkQuiet(rec.tmpPath);
        await unlinkQuiet(rec.objectPath);
      }
    }
    await unlinkQuiet(path.join(stagingDir, name));
  }
  // Remove any staged payload without a record (died before registering).
  for (const name of await listDir(stagingDir)) {
    await unlinkQuiet(path.join(stagingDir, name));
  }
  await rmrfQuiet(stagingDir);
  await rmrfQuiet(path.join(layout.leasesDir, sessionId));
}
