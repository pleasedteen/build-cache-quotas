import fs from 'node:fs/promises';
import path from 'node:path';
import {
  listDir,
  pathExists,
  readJsonFile,
  unlinkQuiet,
  writeFileAtomic,
} from './fsutil.js';
import type { CacheLayout } from './layout.js';
import { sameConfig, type CacheConfig, type EntryMeta } from './policy.js';

/**
 * Durable record of an online quota adjustment.
 *
 * The transaction makes `Cache.reconfigure` crash-atomic across processes:
 *   1. the record (with the full metadata of every victim) is written;
 *   2. victims are moved objects/ -> trash/ and their index records removed;
 *   3. config.json is atomically replaced with the new config — the commit
 *      point;
 *   4. the trashed payloads are unlinked and the record removed.
 *
 * If the adjusting process is killed at any point, the next opener runs
 * {@link recoverResizeTransactions} under the metadata lock and converges
 * to exactly one complete state:
 *   - config.json still equals the OLD config -> ROLLBACK: victim payloads
 *     are moved back and their index metadata restored (including the exact
 *     last-access times);
 *   - config.json already equals the NEW config -> COMMIT: the victim index
 *     records stay gone and `recover()` empties the trash, so budget
 *     occupancy matches the new quota.
 * Healthy unrelated entries are never touched.
 */
export interface ResizeStep {
  meta: EntryMeta;
  /** Exact trash path the victim payload was renamed to (rollback source). */
  trashPath: string;
}

export interface ResizeTxn {
  id: string;
  session: string;
  pid: number;
  createdAt: number;
  oldConfig: CacheConfig;
  newConfig: CacheConfig;
  steps: ResizeStep[];
}

const TEMP_SUFFIX = /\.tmp-\d+-[a-z0-9]+$/i;

/**
 * Resolve every unfinished resize transaction. Must run while holding the
 * cache metadata lock, before the ordinary session/trash recovery (which
 * empties trash and would destroy rollback sources).
 */
export async function recoverResizeTransactions(layout: CacheLayout): Promise<string[]> {
  const recovered: string[] = [];

  for (const name of await listDir(layout.resizeDir)) {
    if (!name.endsWith('.json')) continue; // atomic-write temps are cleaned below
    const txnPath = path.join(layout.resizeDir, name);
    const txn = await readJsonFile<ResizeTxn>(txnPath);
    if (!txn || !Array.isArray(txn.steps) || !txn.oldConfig || !txn.newConfig) {
      // A corrupt/partial record cannot drive recovery; drop it.
      await unlinkQuiet(txnPath);
      continue;
    }

    const config = await readJsonFile<CacheConfig>(layout.configPath);
    if (config && sameConfig(config, txn.newConfig)) {
      // ---- COMMIT branch: the new quota is already authoritative ----
      // Ensure every planned victim index record is absent. Payloads left
      // in trash are cleared by the regular recovery step.
      for (const step of txn.steps) {
        await unlinkQuiet(path.join(layout.indexDir, `${step.meta.keyHash}.json`));
      }
    } else {
      // ---- ROLLBACK branch: the old quota was never committed ----
      for (const step of txn.steps) {
        const objectPath = path.join(layout.objectsDir, step.meta.keyHash);
        const indexPath = path.join(layout.indexDir, `${step.meta.keyHash}.json`);

        // Restore the payload from its resize-specific trash path.
        if (await pathExists(step.trashPath)) {
          if (!(await pathExists(objectPath))) {
            try {
              await fs.rename(step.trashPath, objectPath);
            } catch (err) {
              if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
            }
          } else {
            // Object already in place (e.g. re-published under the same
            // key); the trash copy is redundant garbage.
            await unlinkQuiet(step.trashPath);
          }
        }

        // Restore the exact published metadata (LRU/access set included).
        if (!(await pathExists(indexPath))) {
          await writeFileAtomic(indexPath, JSON.stringify(step.meta));
        }
      }

      // Make sure the persisted quota is the complete old configuration.
      if (!config || !sameConfig(config, txn.oldConfig)) {
        await writeFileAtomic(layout.configPath, JSON.stringify(txn.oldConfig, null, 2));
      }
    }

    await unlinkQuiet(txnPath);
    recovered.push(txn.id);
  }

  // Remove atomic-write temp files left inside the resize directory by a
  // process killed mid-write.
  for (const name of await listDir(layout.resizeDir)) {
    if (TEMP_SUFFIX.test(name)) await unlinkQuiet(path.join(layout.resizeDir, name));
  }

  // A killed config commit can leave `config.json.tmp-<pid>-<rand>` in the
  // cache root; the rename is atomic so config.json itself is either old
  // or new, and the temp is never read.
  for (const name of await listDir(layout.dir)) {
    if (/^config\.json\.tmp-\d+-[a-z0-9]+$/i.test(name)) {
      await unlinkQuiet(path.join(layout.dir, name));
    }
  }

  return recovered;
}
