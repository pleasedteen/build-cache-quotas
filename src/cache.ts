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
  ensureDir,
  metadataRecordExists,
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
} from './policy.js';
import { cleanupSession, recover, RecoveryReport } from './recovery.js';
import { SharedStateStore } from './shared-state.js';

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

export interface ReclaimedEntry {
  key: string;
  keyHash: string;
  size: number;
}

export interface PutResult {
  key: string;
  digest: string;
  size: number;
  /** True when the same content was already published under this key. */
  alreadyCached: boolean;
  /** Entries reclaimed to admit this write (empty for idempotent hits). */
  reclaimed: ReclaimedEntry[];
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
  reclaimed: ReclaimedEntry[];
}

export class Cache {
  readonly dir: string;
  readonly group: string;
  readonly config: CacheConfig;
  /**
   * What opening this handle recovered from dead processes (sessions,
   * staging reservations and leases cleaned, records inspected).
   */
  readonly recoveryReport: RecoveryReport | null = null;
  private readonly layout: CacheLayout;
  private readonly session: string;
  private readonly now: () => number;
  private readonly lock: DirLock;
  private readonly store: SharedStateStore;
  private closed = false;

  constructor(
    options: CacheOptions,
    config: CacheConfig,
    session: string,
    store?: SharedStateStore,
    recoveryReport?: RecoveryReport,
  ) {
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
    this.store = store ?? new SharedStateStore(this.layout);
    if (recoveryReport) this.recoveryReport = recoveryReport;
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
        return { key, digest, size: existing.size, alreadyCached: true, reclaimed: [] };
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

    const outcome = await this.commit(reservation, key, written);
    return {
      key,
      digest: outcome.digest,
      size: outcome.size,
      alreadyCached: outcome.alreadyCached,
      reclaimed: reservation.reclaimed,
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
    return await this.withFreshState(async () => {
      const meta = this.store.getEntry(keyHash);
      if (!meta) return null;
      const objectPath = this.objectPath(keyHash);
      if (!(await pathExists(objectPath))) {
        // Payload lost (e.g. crash mid-reclaim): drop the dangling entry.
        await unlinkQuiet(this.indexPath(keyHash));
        await this.store.append({ v: 1, type: 'drop', keyHash });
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
      await this.store.append({
        v: 1,
        type: 'lease+',
        id: `${this.session}/${leaseId}`,
        keyHash,
      });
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
    return metadataRecordExists(this.indexPath(keyHashOf(key)));
  }

  async stats(): Promise<CacheStats> {
    this.assertOpen();
    return await this.withFreshState(async () => {
      const snap = this.store.toUsageSnapshot();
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
    try {
      await this.lock.withLock(async () => {
        await this.store.catchUp();
        const cleaned = await cleanupSession(this.layout, this.session);
        for (const s of cleaned.stagingRemoved) {
          await this.store.append({ v: 1, type: 'stage-', id: s.id });
        }
        for (const l of cleaned.leasesRemoved) {
          await this.store.append({ v: 1, type: 'lease-', id: l.id });
        }
        await unlinkQuiet(path.join(this.layout.sessionsDir, `${this.session}.json`));
        await this.store.maybeCompact();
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

  private objectPath(keyHash: string): string {
    return path.join(this.layout.objectsDir, keyHash);
  }

  private async entry(keyHash: string): Promise<EntryMeta | null> {
    return readJsonFile<EntryMeta>(this.indexPath(keyHash));
  }

  /**
   * Run `fn` under the metadata lock with the shared state caught up to
   * the latest journaled mutation, compacting the journal afterwards if
   * it grew past the threshold.
   */
  private async withFreshState<T>(fn: () => Promise<T>): Promise<T> {
    return await this.lock.withLock(async () => {
      await this.store.catchUp();
      const result = await fn();
      await this.store.maybeCompact();
      return result;
    });
  }

  /**
   * Admit a write of `size` bytes: reclaim per the quota policy if
   * needed, then register a write-intent record. Payload bytes are
   * written by the caller afterwards, outside the lock.
   */
  private async reserve(key: string, keyHash: string, size: number): Promise<Reservation> {
    const writeId = randomUUID();
    const stagingDir = path.join(this.layout.stagingDir, this.session);
    const tmpPath = path.join(stagingDir, `${writeId}.tmp`);
    const objectPath = this.objectPath(keyHash);
    const recordPath = path.join(stagingDir, `${writeId}.json`);
    const reclaimed: ReclaimedEntry[] = [];

    await this.withFreshState(async () => {
      const plan = planEvictions(this.store.toUsageSnapshot(), this.config, this.group, size);
      for (const victim of plan.evict) {
        // Object to trash first, then the index entry: a crash in between
        // leaves a dangling index record that `get` repairs, never an
        // untracked payload. The trash payload is unlinked within the
        // same critical section, so the budget never observes both the
        // victim and its trash copy; a crash in between leaves the trash
        // file for recovery.
        const trashPath = path.join(this.layout.trashDir, victim.keyHash);
        try {
          await fs.rename(this.objectPath(victim.keyHash), trashPath);
        } catch (err) {
          // Already gone (a crashed peer left the entry dangling): the
          // bytes are free either way; the drop below reconciles peers.
          if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
        }
        await unlinkQuiet(this.indexPath(victim.keyHash));
        await unlinkQuiet(trashPath);
        await this.store.append({ v: 1, type: 'drop', keyHash: victim.keyHash });
        reclaimed.push({ key: victim.key, keyHash: victim.keyHash, size: victim.size });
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
      await this.store.append({
        v: 1,
        type: 'stage+',
        id: `${this.session}/${writeId}`,
        group: this.group,
        size,
      });
    });

    return { writeId, keyHash, tmpPath, objectPath, recordPath, reclaimed };
  }

  /**
   * Atomically publish a fully written payload and register the entry.
   * If another process published the same key while our payload was in
   * flight, our staged payload is rolled back instead: identical content
   * is an idempotent hit, different content a KeyConflictError.
   */
  private async commit(
    reservation: Reservation,
    key: string,
    written: { size: number; digest: string },
  ): Promise<{ digest: string; size: number; alreadyCached: boolean }> {
    const now = this.now();
    let outcome: { digest: string; size: number; alreadyCached: boolean } | null = null;
    await this.withFreshState(async () => {
      const stageId = `${this.session}/${reservation.writeId}`;
      const existing = this.store.getEntry(reservation.keyHash);
      if (existing) {
        await this.store.append({ v: 1, type: 'stage-', id: stageId });
        await unlinkQuiet(reservation.tmpPath);
        await unlinkQuiet(reservation.recordPath);
        if (existing.digest !== written.digest) return; // conflict, handled below
        existing.lastAccess = now; // re-publishing counts as a successful access
        await writeFileAtomic(this.indexPath(reservation.keyHash), JSON.stringify(existing));
        await this.store.append({ v: 1, type: 'access', keyHash: reservation.keyHash, lastAccess: now });
        outcome = { digest: existing.digest, size: existing.size, alreadyCached: true };
        return;
      }
      const meta: EntryMeta = {
        key,
        keyHash: reservation.keyHash,
        group: this.group,
        size: written.size,
        digest: written.digest,
        createdAt: now,
        lastAccess: now, // publishing counts as a successful access
      };
      await fs.rename(reservation.tmpPath, reservation.objectPath);
      await writeFileAtomic(this.indexPath(reservation.keyHash), JSON.stringify(meta));
      await this.store.append({ v: 1, type: 'stage-', id: stageId });
      await this.store.append({ v: 1, type: 'publish', entry: meta });
      // The staging record is unlinked last: if we die before unlinking
      // it, recovery sees the committed entry and re-journals the
      // publish, so no committed write is ever lost to peers.
      await unlinkQuiet(reservation.recordPath);
      outcome = { digest: written.digest, size: written.size, alreadyCached: false };
    });
    if (!outcome) throw new KeyConflictError(key);
    return outcome;
  }

  /** Roll back an admitted write that failed before committing. */
  private async abort(reservation: Reservation): Promise<void> {
    try {
      await this.withFreshState(async () => {
        await this.store.append({
          v: 1,
          type: 'stage-',
          id: `${this.session}/${reservation.writeId}`,
        });
        await unlinkQuiet(reservation.tmpPath);
        await unlinkQuiet(reservation.recordPath);
      });
    } catch {
      // Releasing the reservation must never mask the original error;
      // any leftover is cleaned by recovery.
      await unlinkQuiet(reservation.tmpPath);
      await unlinkQuiet(reservation.recordPath);
    }
  }

  private async markAccess(keyHash: string): Promise<void> {
    await this.withFreshState(async () => {
      const meta = this.store.getEntry(keyHash);
      if (!meta) return;
      meta.lastAccess = this.now();
      await writeFileAtomic(this.indexPath(keyHash), JSON.stringify(meta));
      await this.store.append({ v: 1, type: 'access', keyHash, lastAccess: meta.lastAccess });
    });
  }

  /** A verified-corrupt entry is not a hit; remove it so future lookups miss cleanly. */
  private async removeCorrupt(keyHash: string): Promise<void> {
    const trashPath = path.join(this.layout.trashDir, keyHash);
    await this.withFreshState(async () => {
      try {
        await fs.rename(this.objectPath(keyHash), trashPath);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      }
      await unlinkQuiet(this.indexPath(keyHash));
      await unlinkQuiet(trashPath);
      await this.store.append({ v: 1, type: 'drop', keyHash });
    });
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
        if (self.closed) {
          // close() already removed this session's lease files.
          await unlinkQuiet(leasePath);
          return;
        }
        try {
          await self.withFreshState(async () => {
            await unlinkQuiet(leasePath);
            await self.store.append({
              v: 1,
              type: 'lease-',
              id: `${self.session}/${leaseId}`,
            });
          });
        } catch (err) {
          // The cache directory may already have been removed.
          if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
        }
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
  const store = new SharedStateStore(layout);
  let report: RecoveryReport | null = null;
  const lock = new DirLock(
    layout.lockDir,
    session,
    options.lockStaleMs ?? 30_000,
    options.lockTimeoutMs ?? 15_000,
  );
  await lock.withLock(async () => {
    await store.load();
    report = await recover(layout);
    // Replay the recovery effects into the journal so every open process
    // converges to the recovered state on its next operation.
    for (const entry of report.committed) {
      await store.append({ v: 1, type: 'publish', entry });
    }
    for (const s of report.stagingRemoved) {
      await store.append({ v: 1, type: 'stage-', id: s.id });
    }
    for (const l of report.leasesRemoved) {
      await store.append({ v: 1, type: 'lease-', id: l.id });
    }
    if (report.trashEmptied) {
      await store.append({ v: 1, type: 'trash', bytes: 0 });
    }
    await store.maybeCompact();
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
  return new Cache(options, config, session, store, report ?? undefined);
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
