import { createHash } from 'node:crypto';
import path from 'node:path';

/**
 * On-disk layout of a cache directory.
 *
 *   <dir>/config.json           cache configuration (metadata, not budgeted)
 *   <dir>/index/<keyHash>.json  one metadata record per published entry
 *   <dir>/objects/<keyHash>     immutable artifact payloads (budgeted)
 *   <dir>/staging/<session>/<writeId>.tmp       payload being written (budgeted)
 *   <dir>/staging/<session>/<writeId>.json      write-intent record (metadata)
 *   <dir>/leases/<session>/<leaseId>.json       active read leases (metadata)
 *   <dir>/sessions/<session>.json               live process registry (metadata)
 *   <dir>/trash/<keyHash>.<ts>   reclaimed payloads awaiting unlink (budgeted)
 *   <dir>/journal/<seq>.json    metadata mutations, one record per change (metadata)
 *   <dir>/state/snapshot.json   compacted shared-state snapshot (metadata)
 *   <dir>/lock/                  mkdir-based mutex for metadata updates
 *
 * The space budget covers objects + staging payloads + trash. Everything
 * else (index, leases, sessions, staging records, journal, snapshots,
 * config) is metadata and is accounted separately (here: not at all).
 *
 * Steady-state operations never enumerate or rescan the index: every
 * mutation is appended to the journal while holding the lock, and each
 * process keeps an in-memory copy of the shared state that it refreshes
 * by reading only the journal records it has not seen yet. The snapshot
 * bounds that catch-up work for processes that open the cache or fall
 * far behind.
 */
export interface CacheLayout {
  dir: string;
  configPath: string;
  indexDir: string;
  objectsDir: string;
  stagingDir: string;
  leasesDir: string;
  sessionsDir: string;
  trashDir: string;
  journalDir: string;
  stateDir: string;
  snapshotPath: string;
  lockDir: string;
}

export function layoutOf(dir: string): CacheLayout {
  const stateDir = path.join(dir, 'state');
  return {
    dir,
    configPath: path.join(dir, 'config.json'),
    indexDir: path.join(dir, 'index'),
    objectsDir: path.join(dir, 'objects'),
    stagingDir: path.join(dir, 'staging'),
    leasesDir: path.join(dir, 'leases'),
    sessionsDir: path.join(dir, 'sessions'),
    trashDir: path.join(dir, 'trash'),
    journalDir: path.join(dir, 'journal'),
    stateDir,
    snapshotPath: path.join(stateDir, 'snapshot.json'),
    lockDir: path.join(dir, 'lock'),
  };
}

export function allDirs(l: CacheLayout): string[] {
  return [
    l.indexDir,
    l.objectsDir,
    l.stagingDir,
    l.leasesDir,
    l.sessionsDir,
    l.trashDir,
    l.journalDir,
    l.stateDir,
  ];
}

/** Keys are arbitrary build fingerprints; they are hashed to a file name. */
export function keyHashOf(key: string): string {
  return createHash('sha256').update(key, 'utf8').digest('hex');
}
