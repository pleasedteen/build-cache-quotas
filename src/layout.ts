import { createHash } from 'node:crypto';
import path from 'node:path';

/**
 * On-disk layout of a cache directory.
 *
 *   <dir>/config.json           cache configuration (metadata, not budgeted)
 *   <dir>/index/<keyHash>.json  one metadata record per published entry
 *   <dir>/objects/<objectName>  immutable artifact payloads (budgeted)
 *   <dir>/retired/<objectName>.json  corrupt payloads still leased by old readers (budgeted)
 *   <dir>/staging/<session>/<writeId>.tmp       payload being written (budgeted)
 *   <dir>/staging/<session>/<writeId>.json      write-intent record (metadata)
 *   <dir>/leases/<session>/<leaseId>.json       active read leases (metadata)
 *   <dir>/sessions/<session>.json               live process registry (metadata)
 *   <dir>/trash/<keyHash>.<ts>   reclaimed payloads awaiting unlink (budgeted)
 *   <dir>/lock/                  mkdir-based mutex for metadata updates
 *
 * The space budget covers objects + staging payloads + trash. Everything
 * else (index, leases, sessions, staging records, config) is metadata and
 * is accounted separately (here: not at all).
 */
export interface CacheLayout {
  dir: string;
  configPath: string;
  indexDir: string;
  objectsDir: string;
  retiredDir: string;
  stagingDir: string;
  leasesDir: string;
  sessionsDir: string;
  trashDir: string;
  lockDir: string;
}

export function layoutOf(dir: string): CacheLayout {
  return {
    dir,
    configPath: path.join(dir, 'config.json'),
    indexDir: path.join(dir, 'index'),
    objectsDir: path.join(dir, 'objects'),
    retiredDir: path.join(dir, 'retired'),
    stagingDir: path.join(dir, 'staging'),
    leasesDir: path.join(dir, 'leases'),
    sessionsDir: path.join(dir, 'sessions'),
    trashDir: path.join(dir, 'trash'),
    lockDir: path.join(dir, 'lock'),
  };
}

export function allDirs(l: CacheLayout): string[] {
  return [l.indexDir, l.objectsDir, l.retiredDir, l.stagingDir, l.leasesDir, l.sessionsDir, l.trashDir];
}

/** Keys are arbitrary build fingerprints; they are hashed to a file name. */
export function keyHashOf(key: string): string {
  return createHash('sha256').update(key, 'utf8').digest('hex');
}

/**
 * Payload file name. Each publish gets a distinct name so that a payload
 * found corrupt can be retired while old readers keep their handle, and
 * a fresh copy can be published under the same key immediately.
 */
export function objectNameOf(keyHash: string, generation: string): string {
  assertParts(keyHash, generation);
  return `${keyHash}-${generation}`;
}

function assertParts(...parts: string[]): void {
  for (const part of parts) {
    if (!/^[a-z0-9-]+$/.test(part)) throw new Error(`invalid cache file name part: ${part}`);
  }
}
