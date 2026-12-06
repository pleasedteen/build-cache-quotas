import { randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import { Readable } from 'node:stream';
import {
  CacheError,
  ConfigError,
  DigestMismatchError,
  KeyConflictError,
} from './errors.js';
import {
  dirSizeBytes,
  ensureDir,
  listDir,
  pathExists,
  readJsonFile,
  sha256OfBuffer,
  sha256OfFile,
  unlinkQuiet,
  writeFileAtomic,
  writeStreaming,
} from './fsutil.js';
import { allDirs, CacheLayout, keyHashOf, layoutOf, objectNameOf } from './layout.js';
import { DirLock } from './lock.js';
import {
  borrowedEntries,
  CacheConfig,
  entryObjectName,
  EntryMeta,
  leaseObjectName,
  LeaseRecord,
  planEvictions,
  RetiredRecord,
  SessionRecord,
  StagingRecord,
  UsageSnapshot,
} from './policy.js';
import { cleanupRetired, cleanupSession, recover } from './recovery.js';

export interface CacheOptions {
  /** Cache directory shared by all processes. */
  dir: string;
  /** Group this process belongs to (must exist in `config.guarantees`). */
  group: string;
  /**
   * Cache configuration. Required when the directory is uninitialized;
   * when the directory already has a config it must match exactly.
   * The guarantees of all groups must sum to the total budget.
   */
  config?: {
    totalBudget: number;
    guarantees: Record<string, number>;
  };
  /** Clock override (testing). Defaults to Date.now. */
  now?: () => number;
  /** Max time to wait for the metadata lock. Default 15000 ms. */
  lockTimeoutMs?: number;
  /** Age after which a lock whose owner died is broken. Default 30000 ms. */
  lockStaleMs?: number;
}

export interface PutResult {
  key: string;
  digest: string;
  size: number;
  /** True when the same content was already published under this key. */
  alreadyCached: boolean;
}

export interface GroupStats {
  publishedBytes: number;
  publishedCount: number;
  stagingBytes: number;
  borrowedBytes: number;
  borrowedCount: number;
}

export interface CacheStats {
  totalBudget: number;
  guarantees: Record<string, number>;
  usedBytes: number;
  freeBytes: number;
  /** Bytes of corrupt payloads kept alive only for readers holding a lease. */
  retiredBytes: number;
  trashBytes: number;
  groups: Record<string, GroupStats>;
}

/** A leased artifact. The payload at `path` cannot be reclaimed until `release()`. */
export interface Artifact {
  readonly key: string;
  readonly digest: string;
  readonly size: number;
  /** Absolute path of the immutable payload; valid until `release()`. */
  readonly path: string;
  /** Read and digest-verify the payload; marks a successful access. */
  read(): Promise<Buffer>;
  /** Digest-verify the payload in place; marks a successful access. */
  verify(): Promise<void>;
  /**
   * Mark a successful access after the caller consumed `path`. The payload
   * is digest-verified first: a corrupt payload is never a hit (and throws
   * a DigestMismatchError). Only this artifact's payload is affected.
   */
  confirm(): Promise<void>;
  /** Stream the payload; call `verify()`/`confirm()` afterwards to mark a hit. */
  createReadStream(): Readable;
  /** End the read; allows the entry to be reclaimed again. */
  release(): Promise<void>;
}

interface Reservation {
  writeId: string;
  keyHash: string;
  objectName: string;
  tmpPath: string;
  objectPath: string;
  recordPath: string;
}

export class Cache {
  readonly dir: string;
  readonly group: string;
  readonly config: CacheConfig;
  private readonly layout: CacheLayout;
  private readonly session: string;
  private readonly now: () => number;
  private readonly lock: DirLock;
  private closed = false;

  constructor(options: CacheOptions, config: CacheConfig, session: string) {
    this.dir = options.dir;
    this.group = options.group;
    this.config = config;
    this.layout = layoutOf(options.dir);
    this.session = session;
    this.now = options.now ?? Date.now;
    this.lock = new DirLock(
      this.layout.lockDir,
      session,
      options.lockStaleMs ?? 30_000,
      options.lockTimeoutMs ?? 15_000,
    );
  }

  /**
   * Publish an immutable artifact under `key`. The entry becomes visible
   * to other processes only after the payload is fully written, fsynced
   * and atomically renamed into place. Publishing counts as a successful
   * access. Re-publishing identical content is an idempotent hit;
   * publishing different content under the same key is a KeyConflictError.
   *
   * For streams, the exact byte `size` must be declared up front so the
   * write can be admitted against the budget before transmission starts.
   *
   * Throws OutOfSpaceError when reclaiming every reclaimable entry still
   * leaves insufficient space.
   */
  async put(
    key: string,
    data: Buffer | Readable,
    opts?: { size?: number },
  ): Promise<PutResult> {
    this.assertOpen();
    const keyHash = keyHashOf(key);
    const declaredSize = Buffer.isBuffer(data) ? data.length : opts?.size;
    if (declaredSize === undefined) {
      throw new CacheError('E_CACHE_SIZE', `put("${key}"): stream puts require opts.size`);
    }
    if (declaredSize > this.config.totalBudget) {
      throw new CacheError(
        'E_CACHE_SIZE',
        `put("${key}"): ${declaredSize} bytes exceeds the total budget ${this.config.totalBudget}`,
      );
    }

    // Fast path for buffers: identical content already published *and
    // still verifiable*? A digest match against the input is only trusted
    // together with the recorded digest AND a verified payload. Corrupt
    // payloads must not turn an identical re-publish into a hit.
    if (Buffer.isBuffer(data)) {
      const digest = sha256OfBuffer(data);
      const existing = await this.entry(keyHash);
      if (existing) {
        if (existing.digest !== digest) throw new KeyConflictError(key);
        if (await this.payloadIntact(existing)) {
          await this.markAccess(keyHash);
          return { key, digest, size: existing.size, alreadyCached: true };
        }
        // Corrupt: retire it below, then publish a fresh copy.
      }
    }

    const reservation = await this.reserve(key, keyHash, declaredSize);
    let written: { size: number; digest: string };
    try {
      written = await writeStreaming(reservation.tmpPath, data);
    } catch (err) {
      await this.abort(reservation);
      throw err;
    }
    if (written.size !== declaredSize) {
      await this.abort(reservation);
      throw new CacheError(
        'E_CACHE_SIZE',
        `put("${key}"): declared ${declaredSize} bytes but stream produced ${written.size}`,
      );
    }

    const existing = await this.entry(keyHash);
    if (existing) {
      if (existing.digest !== written.digest) {
        await this.abort(reservation);
        throw new KeyConflictError(key);
      }
      // Identical content: only an idempotent hit if the stored payload
      // still passes digest verification; otherwise it is corrupt and the
      // freshly written copy replaces it.
      if (await this.payloadIntact(existing)) {
        await this.abort(reservation);
        await this.markAccess(keyHash);
        return { key, digest: written.digest, size: existing.size, alreadyCached: true };
      }
    }

    const result = await this.commit(reservation, key, written);
    return {
      key,
      digest: written.digest,
      size: written.size,
      alreadyCached: result.alreadyCached,
    };
  }

  /**
   * Look up an artifact and pin it with a read lease. Returns null on a
   * miss. The returned handle keeps the payload alive until `release()`;
   * a hit only counts (and only is one) once the content passed digest
   * verification via `read()`/`verify()` or was confirmed via `confirm()`.
   */
  async get(key: string): Promise<Artifact | null> {
    this.assertOpen();
    const keyHash = keyHashOf(key);
    return await this.lock.withLock(async () => {
      const meta = await this.entry(keyHash);
      if (!meta) return null;
      const objectName = entryObjectName(meta);
      const objectPath = this.objectPath(objectName);
      if (!(await pathExists(objectPath))) {
        // Payload lost (e.g. crash mid-reclaim): drop the dangling entry.
        await unlinkQuiet(this.indexPath(keyHash));
        return null;
      }
      const leaseId = randomUUID();
      const lease: LeaseRecord = {
        key,
        keyHash,
        objectName,
        session: this.session,
        pid: process.pid,
        createdAt: this.now(),
      };
      await ensureDir(path.join(this.layout.leasesDir, this.session));
      await writeFileAtomic(
        path.join(this.layout.leasesDir, this.session, `${leaseId}.json`),
        JSON.stringify(lease),
      );
      return this.makeArtifact(meta, objectName, objectPath, leaseId);
    });
  }

  /** Convenience: full read with digest verification. Null on miss or corruption. */
  async getBuffer(key: string): Promise<Buffer | null> {
    const artifact = await this.get(key);
    if (!artifact) return null;
    try {
      return await artifact.read();
    } catch (err) {
      if (err instanceof DigestMismatchError) return null;
      throw err;
    } finally {
      await artifact.release();
    }
  }

  async has(key: string): Promise<boolean> {
    return pathExists(this.indexPath(keyHashOf(key)));
  }

  async stats(): Promise<CacheStats> {
    this.assertOpen();
    return await this.lock.withLock(async () => {
      const snap = await this.scanUsage();
      const groups: Record<string, GroupStats> = {};
      for (const g of Object.keys(this.config.guarantees)) {
        const own = snap.entries.filter((e) => e.group === g);
        const borrowed = borrowedEntries(snap.entries, g, this.config.guarantees[g]!);
        groups[g] = {
          publishedBytes: own.reduce((n, e) => n + e.size, 0),
          publishedCount: own.length,
          stagingBytes: snap.stagingBytes.get(g) ?? 0,
          borrowedBytes: borrowed.reduce((n, e) => n + e.size, 0),
          borrowedCount: borrowed.length,
        };
      }
      const retiredBytes = snap.retiredBytes ?? 0;
      let used = snap.trashBytes + retiredBytes;
      for (const e of snap.entries) used += e.size;
      for (const b of snap.stagingBytes.values()) used += b;
      return {
        totalBudget: this.config.totalBudget,
        guarantees: { ...this.config.guarantees },
        usedBytes: used,
        freeBytes: this.config.totalBudget - used,
        retiredBytes,
        trashBytes: snap.trashBytes,
        groups,
      };
    });
  }

  /** Release this process's leases and unregister; in-flight puts are rolled back. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      await this.lock.withLock(async () => {
        await cleanupSession(this.layout, this.session);
        await cleanupRetired(this.layout);
        await unlinkQuiet(path.join(this.layout.sessionsDir, `${this.session}.json`));
      });
    } catch (err) {
      // The cache directory may already have been removed; then there is
      // nothing left to clean up.
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
    }
  }

  // ------------------------------------------------------------------

  private assertOpen(): void {
    if (this.closed) throw new CacheError('E_CACHE_CLOSED', 'cache handle is closed');
  }

  private indexPath(keyHash: string): string {
    return path.join(this.layout.indexDir, `${keyHash}.json`);
  }

  private objectPath(objectName: string): string {
    return path.join(this.layout.objectsDir, objectName);
  }

  private retiredPath(objectName: string): string {
    return path.join(this.layout.retiredDir, `${objectName}.json`);
  }

  /** True when the entry's payload still passes digest verification. */
  private async payloadIntact(meta: EntryMeta): Promise<boolean> {
    const objectPath = this.objectPath(entryObjectName(meta));
    try {
      return (await sha256OfFile(objectPath)) === meta.digest;
    } catch {
      return false; // missing payload is just as unusable as a corrupt one
    }
  }

  private async entry(keyHash: string): Promise<EntryMeta | null> {
    return readJsonFile<EntryMeta>(this.indexPath(keyHash));
  }

  private async scanUsage(): Promise<UsageSnapshot> {
    const entries: EntryMeta[] = [];
    for (const name of await listDir(this.layout.indexDir)) {
      if (!name.endsWith('.json')) continue;
      const meta = await readJsonFile<EntryMeta>(path.join(this.layout.indexDir, name));
      if (meta) entries.push(meta);
    }

    let retiredBytes = 0;
    for (const name of await listDir(this.layout.retiredDir)) {
      if (!name.endsWith('.json')) continue;
      const rec = await readJsonFile<RetiredRecord>(path.join(this.layout.retiredDir, name));
      if (rec) retiredBytes += rec.size;
    }

    const stagingBytes = new Map<string, number>();
    for (const sessionDir of await listDir(this.layout.stagingDir)) {
      const dir = path.join(this.layout.stagingDir, sessionDir);
      for (const name of await listDir(dir)) {
        if (!name.endsWith('.json')) continue;
        const rec = await readJsonFile<StagingRecord>(path.join(dir, name));
        if (!rec) continue;
        stagingBytes.set(rec.group, (stagingBytes.get(rec.group) ?? 0) + rec.size);
      }
    }

    const leased = new Set<string>();
    for (const sessionDir of await listDir(this.layout.leasesDir)) {
      const dir = path.join(this.layout.leasesDir, sessionDir);
      for (const name of await listDir(dir)) {
        if (!name.endsWith('.json')) continue;
        const rec = await readJsonFile<LeaseRecord>(path.join(dir, name));
        if (rec) leased.add(leaseObjectName(rec));
      }
    }

    const trashBytes = await dirSizeBytes(this.layout.trashDir);
    return { entries, stagingBytes, retiredBytes, trashBytes, leased };
  }

  /**
   * Admit a write of `size` bytes: reclaim per the quota policy if needed,
   * then register a write-intent record. Payload bytes are written by the
   * caller afterwards, outside the lock.
   */
  private async reserve(key: string, keyHash: string, size: number): Promise<Reservation> {
    const writeId = randomUUID();
    const objectName = objectNameOf(keyHash, writeId);
    const stagingDir = path.join(this.layout.stagingDir, this.session);
    const tmpPath = path.join(stagingDir, `${writeId}.tmp`);
    const objectPath = this.objectPath(objectName);
    const recordPath = path.join(stagingDir, `${writeId}.json`);
    const trashed: string[] = [];

    // Digest-verify the incumbent outside the metadata lock (payloads can
    // be large); no lock is held while hashing.
    const pre = await this.entry(keyHash);
    const preIntact = pre === null ? false : await this.payloadIntact(pre);

    await this.lock.withLock(async () => {
      // A corrupt incumbent is not an idempotent hit: take it out of service
      // up front so replacing it does not need space for both copies (an
      // incumbent still pinned by a reader stays budgeted as retired). If
      // the incumbent changed under us, leave the new one alone.
      const existing = await this.entry(keyHash);
      if (
        existing &&
        pre &&
        entryObjectName(existing) === entryObjectName(pre) &&
        existing.digest === pre.digest &&
        !preIntact
      ) {
        await unlinkQuiet(this.indexPath(keyHash));
        const trashPath = await this.retirePayload(existing);
        // An unpinned corrupt copy is gone for good: unlink it now so the
        // space it held is available to the replacement in the plan below.
        // (Its trash path would otherwise still be counted as budgeted.)
        if (trashPath) await unlinkQuiet(trashPath);
      }

      const snap = await this.scanUsage();
      const plan = planEvictions(snap, this.config, this.group, size, {
        // A write may never reclaim the very entry it is re-publishing.
        excludeKeyHash: keyHash,
      });
      for (const victim of plan.evict) {
        // Payload to trash first, then the index entry: a crash in between
        // leaves a dangling index record that `get` repairs, never an
        // untracked payload.
        const victimObject = entryObjectName(victim);
        const trashPath = path.join(
          this.layout.trashDir,
          `${victim.keyHash}.${randomUUID().slice(0, 8)}`,
        );
        try {
          await fs.rename(this.objectPath(victimObject), trashPath);
          trashed.push(trashPath);
        } catch (err) {
          if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
        }
        await unlinkQuiet(this.indexPath(victim.keyHash));
      }
      const rec: StagingRecord = {
        key,
        keyHash,
        group: this.group,
        size,
        session: this.session,
        pid: process.pid,
        tmpPath,
        objectPath,
        createdAt: this.now(),
      };
      await ensureDir(stagingDir);
      await writeFileAtomic(recordPath, JSON.stringify(rec));
    });

    // Reclaimed payloads count toward the budget until actually unlinked;
    // do it right away, outside the lock. If we die first, recovery
    // empties the trash.
    for (const p of trashed) await unlinkQuiet(p);

    return { writeId, keyHash, objectName, tmpPath, objectPath, recordPath };
  }

  /**
   * Atomically publish a fully written payload and register the entry. If
   * an identical entry reappeared in the meantime it is an idempotent hit
   * only when its payload verifies; a corrupt payload is retired here and
   * replaced by the freshly written copy.
   */
  private async commit(
    reservation: Reservation,
    key: string,
    written: { size: number; digest: string },
  ): Promise<{ alreadyCached: boolean }> {
    const objectName = reservation.objectName;
    const now = this.now();
    const meta: EntryMeta = {
      key,
      keyHash: reservation.keyHash,
      group: this.group,
      size: written.size,
      digest: written.digest,
      objectName,
      createdAt: now,
      lastAccess: now, // publishing counts as a successful access
    };
    let retiredNow: string | null = null;
    let alreadyCached = false;

    // Verify a concurrently published identical entry outside the lock.
    const pre = await this.entry(reservation.keyHash);
    const preIntact = pre === null ? false : await this.payloadIntact(pre);

    await this.lock.withLock(async () => {
      const current = await this.entry(reservation.keyHash);
      if (current) {
        if (current.digest !== written.digest) {
          await unlinkQuiet(reservation.tmpPath);
          await unlinkQuiet(reservation.recordPath);
          throw new KeyConflictError(key);
        }
        // Only trust the pre-check when the entry is still the same copy.
        const same = pre !== null && entryObjectName(current) === entryObjectName(pre);
        const intact = same ? preIntact : await this.payloadIntact(current);
        if (intact) {
          await unlinkQuiet(reservation.tmpPath);
          await unlinkQuiet(reservation.recordPath);
          alreadyCached = true;
          return;
        }
        // The stored copy is corrupt: retire it (readers may still hold a
        // path to it) and publish the fresh copy in its place. No new
        // reader can reach it once the index entry is gone.
        await unlinkQuiet(this.indexPath(reservation.keyHash));
        retiredNow = await this.retirePayload(current);
      }
      await fs.rename(reservation.tmpPath, this.objectPath(objectName));
      await writeFileAtomic(this.indexPath(reservation.keyHash), JSON.stringify(meta));
      await unlinkQuiet(reservation.recordPath);
    });

    if (retiredNow) await unlinkQuiet(retiredNow);
    return { alreadyCached };
  }

  /**
   * Take an out-of-service payload out of the budget. If live readers
   * still hold a lease on it, it is kept (and budgeted) under a retired
   * record until the last lease ends; otherwise it is moved to trash.
   * Returns a trash path to unlink, or null when the payload is kept for
   * old readers. Must run under the lock.
   */
  private async retirePayload(meta: EntryMeta): Promise<string | null> {
    const objectName = entryObjectName(meta);
    if (await pathExists(this.retiredPath(objectName))) return null; // already tracked
    if (!(await pathExists(this.objectPath(objectName)))) return null;
    const record: RetiredRecord = {
      objectName,
      keyHash: meta.keyHash,
      group: meta.group,
      size: meta.size,
      digest: meta.digest,
      createdAt: this.now(),
    };
    if (await this.anyLeaseFor(objectName)) {
      await writeFileAtomic(this.retiredPath(objectName), JSON.stringify(record));
      return null;
    }
    const trashName = `${objectName}.${randomUUID().slice(0, 8)}`;
    const trashPath = path.join(this.layout.trashDir, trashName);
    try {
      await fs.rename(this.objectPath(objectName), trashPath);
      return trashPath;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      return null;
    }
  }

  /** Roll back an admitted write that failed before committing. */
  private async abort(reservation: Reservation): Promise<void> {
    await unlinkQuiet(reservation.tmpPath);
    await unlinkQuiet(reservation.recordPath);
  }

  /**
   * Refresh the entry's last successful access. When `objectName` is given
   * (an artifact handle) the update only applies if the index still
   * publishes that exact payload: an old handle can never refresh a newer
   * copy published after its payload was retired.
   */
  private async markAccess(keyHash: string, objectName?: string): Promise<void> {
    await this.lock.withLock(async () => {
      const meta = await this.entry(keyHash);
      if (!meta) return;
      if (objectName !== undefined && entryObjectName(meta) !== objectName) return;
      meta.lastAccess = this.now();
      await writeFileAtomic(this.indexPath(keyHash), JSON.stringify(meta));
    });
  }

  /**
   * A verified-corrupt payload is not a hit. Holds only if this handle's
   * payload is still the published one: then the index entry is removed so
   * new lookups miss, and the payload is retired. An old handle can only
   * ever affect its own retired copy, never the replacement.
   */
  private async removeCorrupt(meta: EntryMeta): Promise<void> {
    const objectName = entryObjectName(meta);
    let trashPath: string | null = null;
    await this.lock.withLock(async () => {
      const current = await this.entry(meta.keyHash);
      if (
        current &&
        entryObjectName(current) === objectName &&
        current.digest === meta.digest
      ) {
        await unlinkQuiet(this.indexPath(meta.keyHash));
        // No new reader can reach the retired payload once the entry is
        // gone, so only leases that already pinned it keep it alive.
        trashPath = await this.retirePayload(meta);
        return;
      }
      // Not the published copy anymore: it was replaced or retired earlier.
      // Cleaning it up is this handle's own concern; it never touches the
      // replacement.
      trashPath = await this.retirePayload(meta);
    });
    if (trashPath) await unlinkQuiet(trashPath);
  }

  /** True if any live lease in the cache pins this payload. */
  private async anyLeaseFor(objectName: string): Promise<boolean> {
    for (const sessionDir of await listDir(this.layout.leasesDir)) {
      const dir = path.join(this.layout.leasesDir, sessionDir);
      for (const name of await listDir(dir)) {
        if (!name.endsWith('.json')) continue;
        const rec = await readJsonFile<LeaseRecord>(path.join(dir, name));
        if (rec && leaseObjectName(rec) === objectName) return true;
      }
    }
    return false;
  }

  /**
   * Drop a retired payload once no live lease references it anymore.
   * Called when a lease is released. Returns nothing; the payload is
   * moved to trash under the lock and unlinked outside it.
   */
  private async finalizeRetired(objectName: string): Promise<void> {
    if (!(await pathExists(this.retiredPath(objectName)))) return;
    let trashPath: string | null = null;
    await this.lock.withLock(async () => {
      if (await this.anyLeaseFor(objectName)) return;
      await unlinkQuiet(this.retiredPath(objectName));
      const name = `${objectName}.${randomUUID().slice(0, 8)}`;
      trashPath = path.join(this.layout.trashDir, name);
      try {
        await fs.rename(this.objectPath(objectName), trashPath);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
        trashPath = null;
      }
    });
    if (trashPath) await unlinkQuiet(trashPath);
  }


  private makeArtifact(
    meta: EntryMeta,
    objectName: string,
    objectPath: string,
    leaseId: string,
  ): Artifact {
    const leasePath = path.join(this.layout.leasesDir, this.session, `${leaseId}.json`);
    let released = false;
    const self = this;
    return {
      key: meta.key,
      digest: meta.digest,
      size: meta.size,
      path: objectPath,
      async read(): Promise<Buffer> {
        const buf = await fs.readFile(objectPath);
        if (sha256OfBuffer(buf) !== meta.digest) {
          await self.removeCorrupt(meta);
          throw new DigestMismatchError(meta.key);
        }
        await self.markAccess(meta.keyHash, objectName);
        return buf;
      },
      async verify(): Promise<void> {
        if ((await sha256OfFile(objectPath)) !== meta.digest) {
          await self.removeCorrupt(meta);
          throw new DigestMismatchError(meta.key);
        }
        await self.markAccess(meta.keyHash, objectName);
      },
      async confirm(): Promise<void> {
        // Confirming counts as a hit only when the held payload still
        // passes digest verification.
        if (!(await self.payloadAtPathIntact(objectPath, meta.digest))) {
          await self.removeCorrupt(meta);
          throw new DigestMismatchError(meta.key);
        }
        await self.markAccess(meta.keyHash, objectName);
      },
      createReadStream(): Readable {
        return createReadStream(objectPath);
      },
      async release(): Promise<void> {
        if (released) return;
        released = true;
        await unlinkQuiet(leasePath);
        await self.finalizeRetired(objectName);
      },
    };
  }

  private async payloadAtPathIntact(objectPath: string, digest: string): Promise<boolean> {
    try {
      return (await sha256OfFile(objectPath)) === digest;
    } catch {
      return false;
    }
  }
}

/**
 * Open (and if needed initialize) a shared cache directory. Opening runs
 * crash recovery: staging payloads and read leases of dead processes are
 * cleaned up; intact published artifacts are always kept.
 */
export async function openCache(options: CacheOptions): Promise<Cache> {
  const layout = layoutOf(options.dir);
  for (const d of allDirs(layout)) await ensureDir(d);

  let config: CacheConfig;
  const existing = await readJsonFile<CacheConfig>(layout.configPath);
  if (existing) {
    validateConfig(existing);
    if (options.config) {
      const wanted: CacheConfig = { version: 1, ...options.config };
      if (JSON.stringify(existing) !== JSON.stringify(wanted)) {
        throw new ConfigError(
          `cache at ${options.dir} already initialized with a different config ` +
            `(existing ${JSON.stringify(existing)}, requested ${JSON.stringify(wanted)})`,
        );
      }
    }
    config = existing;
  } else {
    if (!options.config) {
      throw new ConfigError(`cache at ${options.dir} is not initialized; pass options.config`);
    }
    config = { version: 1, ...options.config };
    validateConfig(config);
    await writeFileAtomic(layout.configPath, JSON.stringify(config, null, 2));
  }
  if (config.guarantees[options.group] === undefined) {
    throw new ConfigError(
      `group "${options.group}" has no guarantee; known groups: ${Object.keys(config.guarantees).join(', ')}`,
    );
  }

  const session = `${process.pid}-${Date.now()}-${randomUUID().slice(0, 8)}`;
  const cache = new Cache(options, config, session);
  const lock = new DirLock(
    layout.lockDir,
    session,
    options.lockStaleMs ?? 30_000,
    options.lockTimeoutMs ?? 15_000,
  );
  await lock.withLock(async () => {
    await recover(layout);
    const rec: SessionRecord = {
      pid: process.pid,
      group: options.group,
      startedAt: Date.now(),
    };
    await writeFileAtomic(
      path.join(layout.sessionsDir, `${session}.json`),
      JSON.stringify(rec),
    );
  });
  return cache;
}

function validateConfig(config: CacheConfig): void {
  if (!(config.totalBudget > 0)) {
    throw new ConfigError(`totalBudget must be positive, got ${config.totalBudget}`);
  }
  const groups = Object.keys(config.guarantees ?? {});
  if (groups.length === 0) throw new ConfigError('at least one group guarantee is required');
  let sum = 0;
  for (const g of groups) {
    const v = config.guarantees[g]!;
    if (!(v >= 0)) throw new ConfigError(`guarantee for group "${g}" must be >= 0, got ${v}`);
    sum += v;
  }
  if (sum !== config.totalBudget) {
    throw new ConfigError(
      `group guarantees must sum to the total budget: ${sum} !== ${config.totalBudget}`,
    );
  }
}
