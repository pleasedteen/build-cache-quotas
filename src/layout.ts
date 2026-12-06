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
 *   <dir>/trash/<reclaimId>                     reclaimed payloads awaiting unlink (budgeted)
 *   <dir>/reclaims/<reclaimId>.json             reclaim journal: makes object->trash
 *                                               renames crash-recoverable (metadata)
 *   <dir>/lock/                  mkdir-based mutex for metadata updates
 *
 * The space budget covers objects + staging payloads + trash. Everything
 * else (index, leases, sessions, staging records, reclaim journals,
 * config) is metadata and is accounted separately (here: not at all).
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
  reclaimsDir: string;
  lockDir: string;
}

export function layoutOf(dir: string): CacheLayout {
  return {
    dir,
    configPath: path.join(dir, 'config.json'),
    indexDir: path.join(dir, 'index'),
    objectsDir: path.join(dir, 'objects'),
    stagingDir: path.join(dir, 'staging'),
    leasesDir: path.join(dir, 'leases'),
    sessionsDir: path.join(dir, 'sessions'),
    trashDir: path.join(dir, 'trash'),
    reclaimsDir: path.join(dir, 'reclaims'),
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
    l.reclaimsDir,
  ];
}

/** Keys are arbitrary build fingerprints; they are hashed to a file name. */
export function keyHashOf(key: string): string {
  return createHash('sha256').update(key, 'utf8').digest('hex');
}
