import path from 'node:path';
import {
  isProcessAlive,
  listDir,
  readJsonFile,
  rmrfQuiet,
  unlinkQuiet,
} from './fsutil.js';
import { CacheLayout } from './layout.js';
import { EntryMeta, LeaseRecord, SessionRecord, StagingRecord } from './policy.js';

/** How many metadata records recovery inspected, by kind. */
export interface RecoveryCheckCounts {
  sessions: number;
  stagingRecords: number;
  leaseRecords: number;
  listings: number;
}

export interface SessionCleanup {
  /** Write reservations removed (id is stable across the journal). */
  stagingRemoved: { id: string; group: string; size: number }[];
  /** Read leases removed. */
  leasesRemoved: { id: string; keyHash: string }[];
  /**
   * Entries whose write committed (index record exists) but whose
   * staging record was never unlinked — the committing process died
   * before it could journal the publish, so peers must be told.
   */
  committed: EntryMeta[];
  checked: RecoveryCheckCounts;
}

export interface RecoveryReport extends SessionCleanup {
  reclaimedSessions: string[];
  /** Trash payloads left behind by dead processes were unlinked. */
  trashEmptied: boolean;
}

function emptyCleanup(): SessionCleanup {
  return {
    stagingRemoved: [],
    leasesRemoved: [],
    committed: [],
    checked: { sessions: 0, stagingRecords: 0, leaseRecords: 0, listings: 0 },
  };
}

/**
 * Crash recovery. Runs while holding the cache lock, typically right
 * after opening the cache.
 *
 * Only unfinished operations are inspected: the session registry, the
 * write-intent records and read leases of *dead* processes, and the
 * trash directory. Published entries and object payloads are never
 * scanned or touched, so intact published artifacts always survive —
 * the number of records checked does not grow with the cache size.
 */
export async function recover(layout: CacheLayout): Promise<RecoveryReport> {
  const report: RecoveryReport = {
    ...emptyCleanup(),
    reclaimedSessions: [],
    trashEmptied: false,
  };

  const sessionNames = await listDir(layout.sessionsDir);
  report.checked.listings += 1;
  for (const name of sessionNames) {
    if (!name.endsWith('.json')) continue;
    const sessionId = name.slice(0, -'.json'.length);
    const rec = await readJsonFile<SessionRecord>(path.join(layout.sessionsDir, name));
    report.checked.sessions += 1;
    if (rec && isProcessAlive(rec.pid)) continue; // live process, leave it alone

    const cleaned = await cleanupSession(layout, sessionId);
    mergeCleanup(report, cleaned);
    await unlinkQuiet(path.join(layout.sessionsDir, name));
    report.reclaimedSessions.push(sessionId);
  }

  // Payloads that were reclaimed but not yet unlinked when a process died.
  const trashNames = await listDir(layout.trashDir);
  report.checked.listings += 1;
  for (const name of trashNames) {
    report.trashEmptied = true;
    await unlinkQuiet(path.join(layout.trashDir, name));
  }

  return report;
}

/**
 * Remove everything a (dead or closing) session may have left behind:
 * read leases, in-flight write payloads, and write-intent records. A
 * write whose entry already reached the index committed successfully,
 * so its payload is kept and its metadata is returned for
 * reconciliation — only the record is dropped.
 */
export async function cleanupSession(
  layout: CacheLayout,
  sessionId: string,
): Promise<SessionCleanup> {
  const out = emptyCleanup();
  const stagingDir = path.join(layout.stagingDir, sessionId);
  const stagingNames = await listDir(stagingDir);
  out.checked.listings += 1;
  for (const name of stagingNames) {
    if (!name.endsWith('.json')) continue;
    const rec = await readJsonFile<StagingRecord>(path.join(stagingDir, name));
    out.checked.stagingRecords += 1;
    if (rec) {
      const indexPath = path.join(layout.indexDir, `${rec.keyHash}.json`);
      const committedMeta = await readJsonFile<EntryMeta>(indexPath);
      out.checked.stagingRecords += 1;
      if (committedMeta) {
        // The write committed; only its record is dropped. Surface the
        // committed entry so the publish can be journaled for peers in
        // case the committing process died before doing so itself.
        out.committed.push(committedMeta);
      } else {
        // The write never committed: drop its staged payload and any
        // object renamed into place by a commit that crashed midway.
        await unlinkQuiet(rec.tmpPath);
        await unlinkQuiet(rec.objectPath);
      }
      out.stagingRemoved.push({
        id: `${sessionId}/${name.slice(0, -'.json'.length)}`,
        group: rec.group,
        size: rec.size,
      });
    }
    await unlinkQuiet(path.join(stagingDir, name));
  }
  // Remove any staged payload without a record (died before registering).
  const strayPayloads = await listDir(stagingDir);
  out.checked.listings += 1;
  for (const name of strayPayloads) {
    await unlinkQuiet(path.join(stagingDir, name));
  }
  await rmrfQuiet(stagingDir);

  const leasesDir = path.join(layout.leasesDir, sessionId);
  const leaseNames = await listDir(leasesDir);
  out.checked.listings += 1;
  for (const name of leaseNames) {
    if (!name.endsWith('.json')) continue;
    const rec = await readJsonFile<LeaseRecord>(path.join(leasesDir, name));
    out.checked.leaseRecords += 1;
    if (rec) {
      out.leasesRemoved.push({
        id: `${sessionId}/${name.slice(0, -'.json'.length)}`,
        keyHash: rec.keyHash,
      });
    }
  }
  await rmrfQuiet(leasesDir);
  return out;
}

function mergeCleanup(target: SessionCleanup, cleaned: SessionCleanup): void {
  target.stagingRemoved.push(...cleaned.stagingRemoved);
  target.leasesRemoved.push(...cleaned.leasesRemoved);
  target.committed.push(...cleaned.committed);
  target.checked.sessions += cleaned.checked.sessions;
  target.checked.stagingRecords += cleaned.checked.stagingRecords;
  target.checked.leaseRecords += cleaned.checked.leaseRecords;
  target.checked.listings += cleaned.checked.listings;
}
