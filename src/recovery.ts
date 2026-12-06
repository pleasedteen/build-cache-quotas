import path from 'node:path';
import {
  listDir,
  pathExists,
  readJsonFile,
  rmrfQuiet,
  unlinkQuiet,
} from './fsutil.js';
import { isSameProcess } from './process.js';
import { CacheLayout } from './layout.js';
import { SessionRecord, StagingRecord } from './policy.js';

/**
 * Decide whether a registered session still belongs to a running process.
 *
 * The check is incarnation-aware: a live pid whose process start time does
 * not match the record means the pid was recycled by a different process,
 * so the original session is dead and its reservations/leases are safe to
 * reclaim. A SIGSTOPped process is still the same incarnation and counts as
 * live, so a paused writer keeps its reservation and read protection.
 */
export function sessionIsLive(rec: SessionRecord): boolean {
  return isSameProcess(rec.pid, rec.pidStart ?? null);
}

/**
 * Remove every session that no longer has a live owner process. Runs while
 * holding the metadata lock, both at cache open and at every write
 * admission, so long-lived clients recover dead peers (including pids that
 * have been reused) without reopening the directory.
 *
 * Only unfinished operation state is inspected: the session registry,
 * write-intent records/staging payloads and read leases of dead sessions.
 * Published index entries and object payloads are never scanned or
 * rewritten; intact published artifacts always survive.
 */
export async function reapDeadSessions(layout: CacheLayout): Promise<string[]> {
  const reclaimed: string[] = [];

  for (const name of await listDir(layout.sessionsDir)) {
    if (!name.endsWith('.json')) continue;
    const sessionId = name.slice(0, -'.json'.length);
    const rec = await readJsonFile<SessionRecord>(path.join(layout.sessionsDir, name));
    if (rec && sessionIsLive(rec)) continue; // live process (even paused): keep its state

    await cleanupSession(layout, sessionId);
    await unlinkQuiet(path.join(layout.sessionsDir, name));
    reclaimed.push(sessionId);
  }

  return reclaimed;
}

/**
 * Empty the trash: payloads reclaimed but not yet unlinked when a process
 * died (or whose unlink raced with a later admission). Trash is budgeted
 * and never referenced by a published entry, so unlinking it is always safe.
 */
export async function sweepTrash(layout: CacheLayout): Promise<void> {
  for (const name of await listDir(layout.trashDir)) {
    await unlinkQuiet(path.join(layout.trashDir, name));
  }
}

/**
 * Crash recovery. Runs while holding the cache lock, typically right after
 * opening the cache (and again at write admission via
 * {@link reconcileUnfinished}).
 *
 * Only unfinished operations are inspected: the session registry, the
 * write-intent records and read leases of *dead* processes, and the trash
 * directory. Published entries and object payloads are never scanned or
 * touched, so intact published artifacts always survive.
 */
export async function recover(layout: CacheLayout): Promise<{ reclaimedSessions: string[] }> {
  const reclaimed = await reapDeadSessions(layout);
  await sweepTrash(layout);
  return { reclaimedSessions: reclaimed };
}

/**
 * Admission-time recovery for a long-lived cache handle: reap dead
 * sessions (releasing their staging reservations and read leases and
 * removing their staging trees) and drop leftover trash. Live sessions —
 * including paused transmissions — are left exactly as they are, so their
 * budget reservations and lease protection remain in force.
 */
export async function reconcileUnfinished(layout: CacheLayout): Promise<string[]> {
  const reclaimed = await reapDeadSessions(layout);
  await sweepTrash(layout);
  return reclaimed;
}

/**
 * Remove everything a (dead or closing) session may have left behind:
 * read leases, in-flight write payloads, and write-intent records. A
 * write whose entry already reached the index committed successfully, so
 * only its record is dropped — the published object is kept.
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
