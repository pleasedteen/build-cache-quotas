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
import { allDirs, CacheLayout, keyHashOf, layoutOf } from './layout.js';
import { DirLock } from './lock.js';
import {
  borrowedEntries,
  CacheConfig,
  EntryMeta,
  LeaseRecord,
  planEvictions,
  planResize,
  QuotaAdjustment,
  sameConfig,
  SessionRecord,
  StagingRecord,
  UsageSnapshot,
  validateCacheConfig,
} from './policy.js';
import { cleanupSession, recover } from './recovery.js';
import { recoverResizeTransactions } from './resize.js';
import type { ResizeTxn } from './resize.js';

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
  /**
   * Testing hook invoked at durable phase boundaries of
   * {@link Cache.reconfigure}. The callback may return a promise that stays
   * pending to freeze the operation at that phase (used by kill-recovery
   * tests). Production code never sets this.
   */
  onResizePhase?: (phase: ResizePhase) => void | Promise<void>;
}

/** Durable phases of a reconfigure transaction, in execution order. */
export type ResizePhase = 'prepared' | 'reclaimed' | 'committed' | 'done';

export interface PutResult {
  key: string;
  digest: string;
  size: number;
  /** True when the same content was already published under this key. */
  alreadyCached: boolean;
}

/** Outcome of a successful online quota adjustment. */
export interface ReconfigureResult {
  /** False when the requested config equals the persisted one (no-op). */
  changed: boolean;
  /** The config now persisted and used by this handle. */
  config: CacheConfig;
  /** Budgeted bytes the planner needed released to fit the new total. */
  requiredBytes: number;
  /** Bytes actually covered by the selected whole-entry victims. */
  freedBytes: number;
  /** Entries reclaimed by the adjustment, in coldest-first reclaim order. */
  reclaimed: EntryMeta[];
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
  /** Mark a successful access without hashing (caller consumed `path`). */
  confirm(): Promise<void>;
  /** Stream the payload; call `verify()`/`confirm()` afterwards to mark a hit. */
  createReadStream(): Readable;
  /** End the read; allows the entry to be reclaimed again. */
  release(): Promise<void>;
}

interface Reservation {
  writeId: string;
  keyHash: string;
  tmpPath: string;
  objectPath: string;
  recordPath: string;
}

export class Cache {
  readonly dir: string;
  readonly group: string;
  /**
   * Mutable cached view of the persisted config. Refreshed from
   * `config.json` at the start of every locked metadata decision
   * (stats / write admission / reconfigure), so a long-lived handle in a
   * build process picks up an online quota change made by another process
   * without being reopened.
   */
  private configValue: CacheConfig;

  /**
   * The quota configuration currently known to this handle (the same
   * document returned by {@link Cache.stats}). It is refreshed lazily from
   * disk; callers needing the latest across processes should use
   * `stats()` or `reconfigure()`.
   */
  get config(): CacheConfig {
    return this.configValue;
  }
  private readonly layout: CacheLayout;
  private readonly session: string;
  private readonly now: () => number;
  private readonly lock: DirLock;
  private readonly onResizePhase?: (phase: ResizePhase) => void | Promise<void>;
  private closed = false;

  constructor(options: CacheOptions, config: CacheConfig, session: string) {
    this.dir = options.dir;
    this.group = options.group;
    this.configValue = config;
    this.layout = layoutOf(options.dir);
    this.session = session;
    this.now = options.now ?? Date.now;
    this.onResizePhase = options.onResizePhase;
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
    // Pick up an online quota change made by another process before the
    // local size sanity check; reserve() re-reads inside the lock and the
    // admission decision itself always uses the latest persisted config.
    await this.refreshConfig();
    const keyHash = keyHashOf(key);
    const declaredSize = Buffer.isBuffer(data) ? data.length : opts?.size;
    if (declaredSize === undefined) {
      throw new CacheError('E_CACHE_SIZE', `put("${key}"): stream puts require opts.size`);
    }
    if (declaredSize > this.configValue.totalBudget) {
      throw new CacheError(
        'E_CACHE_SIZE',
        `put("${key}"): ${declaredSize} bytes exceeds the total budget ${this.configValue.totalBudget}`,
      );
    }

    // Fast path for buffers: identical content already published?
    if (Buffer.isBuffer(data)) {
      const digest = sha256OfBuffer(data);
      const existing = await this.entry(keyHash);
      if (existing) {
        if (existing.digest !== digest) throw new KeyConflictError(key);
        await this.markAccess(keyHash);
        return { key, digest, size: existing.size, alreadyCached: true };
      }
    } else if (await pathExists(this.indexPath(keyHash))) {
      // Stream re-put of an existing key: resolve after hashing below.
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
      await this.abort(reservation);
      if (existing.digest !== written.digest) throw new KeyConflictError(key);
      await this.markAccess(keyHash);
      return { key, digest: written.digest, size: existing.size, alreadyCached: true };
    }

    await this.commit(reservation, key, written);
    return { key, digest: written.digest, size: written.size, alreadyCached: false };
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
      const objectPath = this.objectPath(keyHash);
      if (!(await pathExists(objectPath))) {
        // Payload lost (e.g. crash mid-reclaim): drop the dangling entry.
        await unlinkQuiet(this.indexPath(keyHash));
        return null;
      }
      const leaseId = randomUUID();
      const lease: LeaseRecord = {
        key,
        keyHash,
        session: this.session,
        pid: process.pid,
        createdAt: this.now(),
      };
      await ensureDir(path.join(this.layout.leasesDir, this.session));
      await writeFileAtomic(
        path.join(this.layout.leasesDir, this.session, `${leaseId}.json`),
        JSON.stringify(lease),
      );
      return this.makeArtifact(meta, objectPath, leaseId);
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
      await this.refreshConfig(); // other processes may have reconfigured
      const snap = await this.scanUsage();
      const groups: Record<string, GroupStats> = {};
      for (const g of Object.keys(this.configValue.guarantees)) {
        const own = snap.entries.filter((e) => e.group === g);
        const borrowed = borrowedEntries(snap.entries, g, this.configValue.guarantees[g]!);
        groups[g] = {
          publishedBytes: own.reduce((n, e) => n + e.size, 0),
          publishedCount: own.length,
          stagingBytes: snap.stagingBytes.get(g) ?? 0,
          borrowedBytes: borrowed.reduce((n, e) => n + e.size, 0),
          borrowedCount: borrowed.length,
        };
      }
      let used = snap.trashBytes;
      for (const e of snap.entries) used += e.size;
      for (const b of snap.stagingBytes.values()) used += b;
      return {
        totalBudget: this.configValue.totalBudget,
        guarantees: { ...this.configValue.guarantees },
        usedBytes: used,
        freeBytes: this.configValue.totalBudget - used,
        trashBytes: snap.trashBytes,
        groups,
      };
    });
  }

  /**
   * Online quota adjustment: change the total budget and every group's
   * guarantee in ONE atomic switch. The new guarantees must sum exactly to
   * the new total budget and the set of groups must stay the same.
   *
   * On a scale-down, reclamation is restricted to whole entries in the
   * borrow range newly demarcated by the new guarantees (coldest
   * successful-access first, active read leases skipped). The decision
   * counts published objects plus admitted write reservations plus
   * pending-cleanup trash; if the reclaimable candidates are insufficient
   * it throws `QuotaResizeError` (code `E_CACHE_NOSPC`) BEFORE touching
   * anything, so the old quota and all published entries remain.
   *
   * The switch is crash-atomic via a `resize/<id>.json` transaction: a
   * process killed mid-adjustment is rolled back to the complete old state
   * or completed to the complete new state by the next opener's recovery.
   *
   * Existing handles (in this and other processes) keep working: their
   * next `stats()` or write admission reloads the persisted config. Writes
   * with an already-admitted reservation are never cancelled and may
   * finish committing under the new quota.
   */
  async reconfigure(next: QuotaAdjustment | CacheConfig): Promise<ReconfigureResult> {
    this.assertOpen();
    const newConfig: CacheConfig = {
      version: 1,
      totalBudget: next.totalBudget,
      guarantees: { ...next.guarantees },
    };
    validateCacheConfig(newConfig);

    return await this.lock.withLock(async () => {
      const oldConfig = await this.refreshConfig();
      if (sameConfig(oldConfig, newConfig)) {
        return {
          changed: false,
          config: { ...newConfig, guarantees: { ...newConfig.guarantees } },
          requiredBytes: 0,
          freedBytes: 0,
          reclaimed: [],
        };
      }
      const oldGroups = Object.keys(oldConfig.guarantees).sort();
      const newGroups = Object.keys(newConfig.guarantees).sort();
      if (oldGroups.join('\u0000') !== newGroups.join('\u0000')) {
        throw new ConfigError(
          'reconfigure: the set of groups must remain unchanged ' +
            `(old: ${oldGroups.join(', ') || '<none>'}; new: ${newGroups.join(', ') || '<none>'})`,
        );
      }

      // Pure decision first: a failure throws before any filesystem mutation.
      const snap = await this.scanUsage();
      const plan = planResize(snap, oldConfig, newConfig);

      const resizeId = randomUUID();
      const txn: ResizeTxn = {
        id: resizeId,
        session: this.session,
        pid: process.pid,
        createdAt: this.now(),
        oldConfig: JSON.parse(JSON.stringify(oldConfig)) as CacheConfig,
        newConfig: JSON.parse(JSON.stringify(newConfig)) as CacheConfig,
        steps: plan.evict.map((meta) => ({
          meta: JSON.parse(JSON.stringify(meta)) as EntryMeta,
          trashPath: path.join(this.layout.trashDir, `${meta.keyHash}.resize-${resizeId.slice(0, 8)}`),
        })),
      };
      const txnPath = path.join(this.layout.resizeDir, `${resizeId}.json`);
      await ensureDir(this.layout.resizeDir);
      await writeFileAtomic(txnPath, JSON.stringify(txn, null, 2));
      await this.emitResizePhase('prepared');

      // Reclaim the planned whole entries: object -> resize-specific trash
      // path first, then remove the index record. A crash between the two
      // leaves a restorable transaction; recovery handles either order.
      for (const step of txn.steps) {
        try {
          await fs.rename(this.objectPath(step.meta.keyHash), step.trashPath);
        } catch (err) {
          if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
        }
        await unlinkQuiet(this.indexPath(step.meta.keyHash));
      }
      await this.emitResizePhase('reclaimed');

      // COMMIT POINT: atomically publish the new quota.
      await writeFileAtomic(this.layout.configPath, JSON.stringify(newConfig, null, 2));
      this.configValue = newConfig;
      await this.emitResizePhase('committed');

      // The reclaimed payloads (and any earlier pending-cleanup copies)
      // are now safe to unlink. If we die first, recovery empties trash.
      for (const name of await listDir(this.layout.trashDir)) {
        await unlinkQuiet(path.join(this.layout.trashDir, name));
      }
      await unlinkQuiet(txnPath);
      await this.emitResizePhase('done');

      return {
        changed: true,
        config: { ...newConfig, guarantees: { ...newConfig.guarantees } },
        requiredBytes: plan.requiredBytes,
        freedBytes: plan.freedBytes,
        reclaimed: plan.evict.map((e) => ({ ...e })),
      };
    });
  }

  /** Alias matching the "online quota adjustment" vocabulary. */
  adjustQuota(next: QuotaAdjustment | CacheConfig): Promise<ReconfigureResult> {
    return this.reconfigure(next);
  }

  /** Alias matching the scale-down/resize vocabulary. */
  resizeQuota(next: QuotaAdjustment | CacheConfig): Promise<ReconfigureResult> {
    return this.reconfigure(next);
  }

  /** Alias matching the persisted `config.json` vocabulary. */
  updateConfig(next: QuotaAdjustment | CacheConfig): Promise<ReconfigureResult> {
    return this.reconfigure(next);
  }

  /** Alias for callers that think in terms of setting group quotas. */
  setQuota(next: QuotaAdjustment | CacheConfig): Promise<ReconfigureResult> {
    return this.reconfigure(next);
  }

  /** Release this process's leases and unregister; in-flight puts are rolled back. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      await this.lock.withLock(async () => {
        await cleanupSession(this.layout, this.session);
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

  /**
   * Read the persisted config and adopt it when another process (or this
   * one via reconfigure) changed it. Called while holding the metadata lock
   * for decisions; `put` also calls it outside the lock for its size check
   * because the atomic config rename always yields a complete document.
   */
  private async refreshConfig(): Promise<CacheConfig> {
    const persisted = await readJsonFile<CacheConfig>(this.layout.configPath);
    if (!persisted) {
      throw new ConfigError(`cache config at ${this.layout.configPath} is missing or unreadable`);
    }
    validateCacheConfig(persisted);
    if (!sameConfig(persisted, this.configValue)) {
      this.configValue = persisted;
    }
    return this.configValue;
  }

  private async emitResizePhase(phase: ResizePhase): Promise<void> {
    if (this.onResizePhase) await this.onResizePhase(phase);
  }

  private indexPath(keyHash: string): string {
    return path.join(this.layout.indexDir, `${keyHash}.json`);
  }

  private objectPath(keyHash: string): string {
    return path.join(this.layout.objectsDir, keyHash);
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
        if (rec) leased.add(rec.keyHash);
      }
    }

    const trashBytes = await dirSizeBytes(this.layout.trashDir);
    return { entries, stagingBytes, trashBytes, leased };
  }

  /**
   * Admit a write of `size` bytes: reclaim per the quota policy if needed,
   * then register a write-intent record. Payload bytes are written by the
   * caller afterwards, outside the lock.
   */
  private async reserve(key: string, keyHash: string, size: number): Promise<Reservation> {
    const writeId = randomUUID();
    const stagingDir = path.join(this.layout.stagingDir, this.session);
    const tmpPath = path.join(stagingDir, `${writeId}.tmp`);
    const objectPath = this.objectPath(keyHash);
    const recordPath = path.join(stagingDir, `${writeId}.json`);
    const trashed: string[] = [];

    await this.lock.withLock(async () => {
      const config = await this.refreshConfig();
      const snap = await this.scanUsage();
      const plan = planEvictions(snap, config, this.group, size);
      for (const victim of plan.evict) {
        // Object to trash first, then the index entry: a crash in between
        // leaves a dangling index record that `get` repairs, never an
        // untracked payload.
        const trashPath = path.join(this.layout.trashDir, victim.keyHash);
        try {
          await fs.rename(this.objectPath(victim.keyHash), trashPath);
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

    return { writeId, keyHash, tmpPath, objectPath, recordPath };
  }

  /** Atomically publish a fully written payload and register the entry. */
  private async commit(
    reservation: Reservation,
    key: string,
    written: { size: number; digest: string },
  ): Promise<void> {
    const now = this.now();
    const meta: EntryMeta = {
      key,
      keyHash: reservation.keyHash,
      group: this.group,
      size: written.size,
      digest: written.digest,
      createdAt: now,
      lastAccess: now, // publishing counts as a successful access
    };
    await this.lock.withLock(async () => {
      await fs.rename(reservation.tmpPath, reservation.objectPath);
      await writeFileAtomic(this.indexPath(reservation.keyHash), JSON.stringify(meta));
      await unlinkQuiet(reservation.recordPath);
    });
  }

  /** Roll back an admitted write that failed before committing. */
  private async abort(reservation: Reservation): Promise<void> {
    await unlinkQuiet(reservation.tmpPath);
    await unlinkQuiet(reservation.recordPath);
  }

  private async markAccess(keyHash: string): Promise<void> {
    await this.lock.withLock(async () => {
      const meta = await this.entry(keyHash);
      if (!meta) return;
      meta.lastAccess = this.now();
      await writeFileAtomic(this.indexPath(keyHash), JSON.stringify(meta));
    });
  }

  /** A verified-corrupt entry is not a hit; remove it so future lookups miss cleanly. */
  private async removeCorrupt(keyHash: string): Promise<void> {
    const trashPath = path.join(this.layout.trashDir, keyHash);
    await this.lock.withLock(async () => {
      try {
        await fs.rename(this.objectPath(keyHash), trashPath);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      }
      await unlinkQuiet(this.indexPath(keyHash));
    });
    await unlinkQuiet(trashPath);
  }

  private makeArtifact(meta: EntryMeta, objectPath: string, leaseId: string): Artifact {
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
          await self.removeCorrupt(meta.keyHash);
          throw new DigestMismatchError(meta.key);
        }
        await self.markAccess(meta.keyHash);
        return buf;
      },
      async verify(): Promise<void> {
        if ((await sha256OfFile(objectPath)) !== meta.digest) {
          await self.removeCorrupt(meta.keyHash);
          throw new DigestMismatchError(meta.key);
        }
        await self.markAccess(meta.keyHash);
      },
      async confirm(): Promise<void> {
        await self.markAccess(meta.keyHash);
      },
      createReadStream(): Readable {
        return createReadStream(objectPath);
      },
      async release(): Promise<void> {
        if (released) return;
        released = true;
        await unlinkQuiet(leasePath);
      },
    };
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
    validateCacheConfig(existing);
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
    validateCacheConfig(config);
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
    // Resolve an interrupted online reconfigure first: rollback may need
    // payloads currently sitting in trash, so this precedes trash clearing.
    await recoverResizeTransactions(layout);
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
