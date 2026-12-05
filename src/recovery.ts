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

/**
 * Crash recovery. Runs while holding the cache lock, typically right after
 * opening the cache.
 *
 * Only unfinished operations are inspected: the session registry, the
 * write-intent records and read leases of *dead* processes, and the trash
 * directory. Published entries and object payloads are never scanned or
 * touched, so intact published artifacts always survive.
 */
export async function recover(layout: CacheLayout): Promise<{ reclaimedSessions: string[] }> {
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

  // Payloads that were reclaimed but not yet unlinked when a process died.
  for (const name of await listDir(layout.trashDir)) {
    await unlinkQuiet(path.join(layout.trashDir, name));
  }

  return { reclaimedSessions: reclaimed };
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
