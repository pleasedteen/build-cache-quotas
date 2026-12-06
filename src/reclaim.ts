import { randomUUID } from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import {
  listDir,
  pathExists,
  unlinkQuiet,
  writeFileAtomic,
} from './fsutil.js';
import { CacheLayout } from './layout.js';
import type { FaultHooks } from './faults.js';

/**
 * Journal record for one reclamation. The journal is written *before* the
 * object payload is renamed into trash, so every crash window is
 * deterministic on recovery:
 *
 *   journal written -> object renamed -> index unlinked -> payload unlinked
 *
 * The journal itself is metadata and never counts toward the space budget;
 * the trash payload it describes keeps counting until physically unlinked.
 */
export interface ReclaimRecord {
  reclaimId: string;
  keyHash: string;
  /** Absolute path of the immutable payload in objects/. */
  objectPath: string;
  /** Absolute path the payload is renamed to while awaiting unlink. */
  trashPath: string;
  createdAt: number;
}

export function reclaimRecordPath(layout: CacheLayout, reclaimId: string): string {
  return path.join(layout.reclaimsDir, `${reclaimId}.json`);
}

/**
 * Take an entry offline while holding the metadata lock.
 *
 * The journal is persisted first; the object is renamed into trash only
 * afterwards, and the index entry is removed last. A crash at any point
 * therefore leaves a state that `reconcileReclaims` can finish
 * deterministically (either the entry is fully restored or fully offline).
 */
export async function journalReclaim(
  layout: CacheLayout,
  keyHash: string,
  now: () => number,
  faults?: FaultHooks,
): Promise<ReclaimRecord> {
  const reclaimId = randomUUID();
  const trashPath = path.join(layout.trashDir, reclaimId);
  const objectPath = path.join(layout.objectsDir, keyHash);
  const rec: ReclaimRecord = { reclaimId, keyHash, objectPath, trashPath, createdAt: now() };
  await writeFileAtomic(reclaimRecordPath(layout, reclaimId), JSON.stringify(rec));

  try {
    await fs.rename(objectPath, trashPath);
  } catch (err) {
    // The payload vanished before we moved it (another reclaim already
    // took it): drop the journal and report nothing to unlink.
    if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
    await unlinkQuiet(reclaimRecordPath(layout, reclaimId));
    return { ...rec, trashPath: '' };
  }
  // Fault injection point for tests: the rename reached trash but the
  // index entry still exists, exactly the window a SIGKILL would hit.
  if (faults?.afterTrashRename) await faults.afterTrashRename(rec);

  await unlinkQuiet(path.join(layout.indexDir, `${keyHash}.json`));
  return rec;
}

export interface ReconcileResult {
  /** Trash payloads that still need a physical unlink (caller does it lock-free). */
  pendingUnlink: string[];
  /** keyHashes whose dangling index entries were repaired (payload lost). */
  repairedIndexes: string[];
  /** reclaimIds whose journals were resolved and removed. */
  resolved: string[];
}

/**
 * Finish every unfinished reclamation. Must run while holding the
 * metadata lock. Only reclaim journals and their directly related
 * index/object/trash files are touched; published entries with no journal
 * are never scanned, so repeated runs never disturb unrelated entries.
 *
 * For each journal:
 *  - payload still in objects/, index still present: the rename never
 *    happened -> the reclaim never took effect; drop the journal, entry
 *    stays fully queryable/readable/billed as published.
 *  - payload in trash: the entry is offline (or about to be); remove any
 *    dangling index record and finish the physical delete lock-free later.
 *  - payload already gone: finish metadata cleanup; nothing to unlink.
 */
export async function reconcileReclaims(layout: CacheLayout): Promise<ReconcileResult> {
  const result: ReconcileResult = { pendingUnlink: [], repairedIndexes: [], resolved: [] };

  for (const name of await listDir(layout.reclaimsDir)) {
    if (!name.endsWith('.json')) continue;
    const journalPath = path.join(layout.reclaimsDir, name);
    const rec = await readReclaim(journalPath);
    if (!rec) {
      // Unreadable/partial journal: nothing actionable, remove it.
      await unlinkQuiet(journalPath);
      continue;
    }
    const indexPath = path.join(layout.indexDir, `${rec.keyHash}.json`);
    if (await pathExists(rec.objectPath)) {
      // Rename never happened: the entry survived intact and remains live.
      await unlinkQuiet(journalPath);
      result.resolved.push(rec.reclaimId);
      continue;
    }
    if (await pathExists(indexPath)) {
      // Payload already moved (or lost): the index is dangling. An entry
      // that cannot be read must be offline, never a phantom that has()
      // reports but get() cannot serve.
      await unlinkQuiet(indexPath);
      result.repairedIndexes.push(rec.keyHash);
    }
    if (rec.trashPath && (await pathExists(rec.trashPath))) {
      result.pendingUnlink.push(rec.trashPath);
    }
    await unlinkQuiet(journalPath);
    result.resolved.push(rec.reclaimId);
  }

  // Payloads in trash without a journal (journal write itself was lost,
  // or an older-version cache left one): they are already offline and
  // still consume budget; finish the delete. Any index still pointing at
  // such a payload is dangling and is repaired.
  const journaledTrash = new Set(result.pendingUnlink);
  for (const name of await listDir(layout.trashDir)) {
    const trashPath = path.join(layout.trashDir, name);
    if (journaledTrash.has(trashPath)) continue;
    result.pendingUnlink.push(trashPath);
  }

  return result;
}

/**
 * Repair dangling index entries whose payload is missing without a
 * journal (defence in depth, e.g. externally deleted objects). Lock held.
 */
export async function repairDanglingIndexes(layout: CacheLayout): Promise<string[]> {
  const repaired: string[] = [];
  for (const name of await listDir(layout.indexDir)) {
    if (!name.endsWith('.json')) continue;
    const keyHash = name.slice(0, -'.json'.length);
    if (!(await pathExists(path.join(layout.objectsDir, keyHash)))) {
      await unlinkQuiet(path.join(layout.indexDir, name));
      repaired.push(keyHash);
    }
  }
  return repaired;
}

/**
 * Reconcile reclaim journals under the lock and return any trash
 * payloads that still need a physical unlink. Called before each write
 * admission so leftover reclaims converge even in a long-running process
 * that never reopens. The caller hands the payloads to its detached
 * reaper; this function itself never blocks on an unlink.
 */
export async function sweepPendingReclaims(
  layout: CacheLayout,
  withLock: <T>(fn: () => Promise<T>) => Promise<T>,
): Promise<string[]> {
  const { pendingUnlink } = await withLock(() => reconcileReclaims(layout));
  return pendingUnlink;
}

async function readReclaim(p: string): Promise<ReclaimRecord | null> {
  try {
    const raw = await fs.readFile(p, 'utf8');
    const rec = JSON.parse(raw) as ReclaimRecord;
    if (!rec || typeof rec.keyHash !== 'string' || typeof rec.reclaimId !== 'string') return null;
    return rec;
  } catch {
    return null;
  }
}
