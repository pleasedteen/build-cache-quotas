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
import { FaultHooks } from './faults.js';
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
  SessionRecord,
  StagingRecord,
  UsageSnapshot,
} from './policy.js';
import {
  journalReclaim,
  sweepPendingReclaims,
} from './reclaim.js';
import { TrashReaper } from './reaper.js';
import { cleanupSession, recover } from './recovery.js';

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
   * Test-only fault injection. Simulated failures are handled exactly
   * like the real I/O failures they stand in for.
   */
  faults?: FaultHooks;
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
  readonly config: CacheConfig;
  private readonly layout: CacheLayout;
  private readonly session: string;
  private readonly now: () => number;
  private readonly lock: DirLock;
  private readonly faults?: FaultHooks;
  private readonly reaper: TrashReaper;
  private closed = false;

  constructor(options: CacheOptions, config: CacheConfig, session: string) {
    this.dir = options.dir;
    this.group = options.group;
    this.config = config;
    this.layout = layoutOf(options.dir);
    this.session = session;
    this.now = options.now ?? Date.now;
    this.faults = options.faults;
    this.lock = new DirLock(
      this.layout.lockDir,
      session,
      options.lockStaleMs ?? 30_000,
      options.lockTimeoutMs ?? 15_000,
    );
    this.reaper = new TrashReaper(this.faults);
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
      let used = snap.trashBytes;
      for (const e of snap.entries) used += e.size;
      for (const b of snap.stagingBytes.values()) used += b;
      return {
        totalBudget: this.config.totalBudget,
        guarantees: { ...this.config.guarantees },
        usedBytes: used,
        freeBytes: this.config.totalBudget - used,
        trashBytes: snap.trashBytes,
        groups,
      };
    });
  }

  /** Release this process's leases and unregister; in-flight puts are rolled back. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.reaper.close();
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

  /** Hand recovered trash payloads to this handle's detached reaper. */
  reapTrash(payloads: string[]): void {
    this.reaper.enqueue(payloads);
  }

  private assertOpen(): void {
    if (this.closed) throw new CacheError('E_CACHE_CLOSED', 'cache handle is closed');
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
   *
   * Reclamation is journaled before any payload moves, and physical
   * deletes are handed to the detached trash reaper: a failed or stuck
   * unlink neither aborts the admitted write nor blocks other processes,
   * and the leftover trash keeps consuming budget until a retry removes
   * it.
   */
  private async reserve(key: string, keyHash: string, size: number): Promise<Reservation> {
    const writeId = randomUUID();
    const stagingDir = path.join(this.layout.stagingDir, this.session);
    const tmpPath = path.join(stagingDir, `${writeId}.tmp`);
    const objectPath = this.objectPath(keyHash);
    const recordPath = path.join(stagingDir, `${writeId}.json`);
    const trashToUnlink: string[] = [];

    // Reconcile leftover journals before planning so bytes that are
    // already offline are retried instead of evicting live entries.
    const swept = await sweepPendingReclaims(this.layout, (fn) => this.lock.withLock(fn));
    this.reaper.enqueue(swept);

    await this.lock.withLock(async () => {
      const snap = await this.scanUsage();
      const plan = planEvictions(snap, this.config, this.group, size);
      for (const victim of plan.evict) {
        // Journal first, then move the payload to trash, then drop the
        // index entry. A crash at any point is finished deterministically
        // by reconcileReclaims: the entry ends up either fully live or
        // fully offline — never a dangling index that has() advertises
        // but get() cannot serve.
        const rec = await journalReclaim(this.layout, victim.keyHash, this.now, this.faults);
        if (rec.trashPath) trashToUnlink.push(rec.trashPath);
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

    // Detached physical delete: never blocks the admitted write and is
    // retried until it succeeds; bytes stay billed in trash until then.
    this.reaper.enqueue(trashToUnlink);

    return { writeId, keyHash, tmpPath, objectPath, recordPath };
  }

  /**
   * Atomically publish a fully written payload and register the entry.
   * Runs under the lock. Any failure rolls the reservation back so a
   * failed write never keeps its staging reservation on the budget.
   */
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
      try {
        await fs.rename(reservation.tmpPath, reservation.objectPath);
        await writeFileAtomic(this.indexPath(reservation.keyHash), JSON.stringify(meta));
      } catch (err) {
        // Nothing was published. Drop the write-intent record (which is
        // what charges the reservation) under the lock, and detach the
        // payload cleanup so a stuck unlink cannot wedge the metadata lock.
        await unlinkQuiet(reservation.recordPath);
        void this.unlinkStaging(reservation.tmpPath).catch(() => {});
        if (reservation.tmpPath !== reservation.objectPath) {
          void this.unlinkStaging(reservation.objectPath).catch(() => {});
        }
        throw err;
      }
      await unlinkQuiet(reservation.recordPath);
    });
  }

  /**
   * Roll back an admitted write that failed before committing. Lock-free
   * and fully best-effort: the write-intent record is what charges the
   * reservation, so it is always removed; a payload that survives a failed
   * unlink is uncommitted staging and is swept when the session ends.
   */
  private async abort(reservation: Reservation): Promise<void> {
    await this.rollbackReservation(reservation);
  }

  private async rollbackReservation(reservation: Reservation): Promise<void> {
    await this.unlinkStaging(reservation.tmpPath);
    await unlinkQuiet(reservation.recordPath);
  }

  private async unlinkStaging(p: string): Promise<void> {
    if (this.faults?.unlinkStaging) {
      try {
        await this.faults.unlinkStaging(p);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === 'ENOENT') return;
        // Simulated deletion failure: leave the payload behind; the
        // record removal (or session cleanup) still frees the quota.
        return;
      }
      return;
    }
    await unlinkQuiet(p);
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
    let trashPath = '';
    await this.lock.withLock(async () => {
      const rec = await journalReclaim(this.layout, keyHash, this.now, this.faults);
      trashPath = rec.trashPath;
    });
    // Detached delete; a failure leaves the bytes billed in trash and the
    // reaper retries them.
    if (trashPath) this.reaper.enqueue([trashPath]);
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
  let pendingUnlink: string[] = [];
  await lock.withLock(async () => {
    const report = await recover(layout);
    pendingUnlink = report.pendingUnlink;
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
  // Physical deletes are detached and retried by the reaper: a stuck
  // unlink never blocks open() or other processes, and the payloads stay
  // budgeted in trash until the delete actually succeeds.
  cache.reapTrash(pendingUnlink);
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
