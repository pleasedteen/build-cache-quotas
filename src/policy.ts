import { OutOfSpaceError } from './errors.js';

/** Metadata of one published (immutable) cache entry. */
export interface EntryMeta {
  key: string;
  keyHash: string;
  group: string;
  size: number;
  digest: string;
  /**
   * Payload file name inside `objects/`. Absent in legacy records, where
   * the payload was stored as `objects/<keyHash>`.
   */
  objectName?: string;
  createdAt: number;
  /** Last successful access: publish or digest-verified read. */
  lastAccess: number;
}

/** The payload name of an entry (legacy records fall back to the key hash). */
export function entryObjectName(meta: EntryMeta): string {
  return meta.objectName ?? meta.keyHash;
}

/**
 * A published payload that was found corrupt and retired. It is no longer
 * addressable by `get()`, but readers that already hold a lease keep their
 * handle valid; the payload stays budgeted until the last such lease is
 * released (or its session is recovered as dead).
 */
export interface RetiredRecord {
  objectName: string;
  keyHash: string;
  group: string;
  size: number;
  digest: string;
  createdAt: number;
}

export function leaseObjectName(rec: LeaseRecord): string {
  return rec.objectName ?? rec.keyHash;
}

/** Record describing an admitted, not-yet-committed write. */
export interface StagingRecord {
  key: string;
  keyHash: string;
  group: string;
  size: number;
  session: string;
  pid: number;
  tmpPath: string;
  objectPath: string;
  createdAt: number;
}

export interface SessionRecord {
  pid: number;
  group: string;
  startedAt: number;
}

export interface LeaseRecord {
  key: string;
  keyHash: string;
  /** Payload pinned by this lease (legacy leases fall back to keyHash). */
  objectName?: string;
  session: string;
  pid: number;
  createdAt: number;
}

export interface CacheConfig {
  version: 1;
  totalBudget: number;
  guarantees: Record<string, number>;
}

/** Snapshot of everything the quota policy needs. */
export interface UsageSnapshot {
  entries: EntryMeta[];
  /** Reserved bytes of admitted, in-flight writes, per group. */
  stagingBytes: Map<string, number>;
  /** Bytes of corrupt payloads retired for old readers (global, budgeted). */
  retiredBytes?: number;
  /** Reclaimed payloads not yet unlinked (global, budgeted). */
  trashBytes: number;
  /**
   * Object names currently pinned by a read lease. (Legacy policy tests
   * pass key hashes; entries without an `objectName` fall back to their
   * key hash, so both representations work.)
   */
  leased: Set<string>;
}

export function publishedBytes(entries: EntryMeta[], group: string): number {
  let n = 0;
  for (const e of entries) if (e.group === group) n += e.size;
  return n;
}

function byColdest(a: EntryMeta, b: EntryMeta): number {
  if (a.lastAccess !== b.lastAccess) return a.lastAccess - b.lastAccess;
  if (a.createdAt !== b.createdAt) return a.createdAt - b.createdAt;
  return a.keyHash < b.keyHash ? -1 : a.keyHash > b.keyHash ? 1 : 0;
}

/**
 * The borrowed set of a group: its coldest whole entries whose removal
 * would bring the group back within its guarantee. Computed by walking
 * from the least-recently-successfully-accessed entry until the remainder
 * fits.
 */
export function borrowedEntries(entries: EntryMeta[], group: string, guarantee: number): EntryMeta[] {
  const own = entries.filter((e) => e.group === group).sort(byColdest);
  let remaining = own.reduce((n, e) => n + e.size, 0);
  const borrowed: EntryMeta[] = [];
  for (const e of own) {
    if (remaining <= guarantee) break;
    borrowed.push(e);
    remaining -= e.size;
  }
  return borrowed;
}

export interface EvictionPlan {
  /** Entries to reclaim, in reclaim order. */
  evict: EntryMeta[];
  /** True when the write is covered by its group's guarantee. */
  guaranteed: boolean;
}

/**
 * Decide which entries to reclaim so that `size` more bytes can be
 * written by `group`.
 *
 * Policy:
 *  - If the group's published bytes + its admitted in-flight writes + this
 *    write still fit within the group's guarantee, the write is
 *    "guaranteed": first reclaim the *other* groups' reclaimable borrowed
 *    entries (coldest first), then the group's own entries.
 *  - Any other write may only reclaim the group's own entries.
 *  - Within a group, entries are reclaimed coldest (least recently
 *    successfully accessed) first; entries pinned by a read lease are not
 *    reclaimable.
 *  - If every reclaimable candidate still does not free enough space, the
 *    caller must be able to see that: an OutOfSpaceError is thrown and
 *    nothing is reclaimed.
 */
export function planEvictions(
  snapshot: UsageSnapshot,
  config: CacheConfig,
  group: string,
  size: number,
  opts: { excludeKeyHash?: string } = {},
): EvictionPlan {
  const guarantee = config.guarantees[group];
  if (guarantee === undefined) {
    throw new Error(`unknown cache group "${group}"`);
  }

  let used = snapshot.trashBytes + (snapshot.retiredBytes ?? 0);
  for (const e of snapshot.entries) used += e.size;
  for (const b of snapshot.stagingBytes.values()) used += b;

  const free = config.totalBudget - used;
  const need = size - free;
  const guaranteed =
    publishedBytes(snapshot.entries, group) + (snapshot.stagingBytes.get(group) ?? 0) + size <=
    guarantee;
  if (need <= 0) return { evict: [], guaranteed };

  const candidates: EntryMeta[] = [];
  if (guaranteed) {
    for (const other of Object.keys(config.guarantees)) {
      if (other === group) continue;
      candidates.push(...borrowedEntries(snapshot.entries, other, config.guarantees[other]!));
    }
  }
  candidates.push(...snapshot.entries.filter((e) => e.group === group).sort(byColdest));

  // Never pick the entry currently being re-published: it may still be
  // intact (an idempotent hit) and must not be evicted as a side effect.
  const usable = candidates.filter((c) => c.keyHash !== opts.excludeKeyHash);

  const evict: EntryMeta[] = [];
  let freed = 0;
  for (const c of usable) {
    if (freed >= need) break;
    if (snapshot.leased.has(entryObjectName(c))) continue; // pinned by an active reader
    evict.push(c);
    freed += c.size;
  }
  if (freed < need) {
    let reclaimable = 0;
    for (const c of usable) {
      if (!snapshot.leased.has(entryObjectName(c))) reclaimable += c.size;
    }
    throw new OutOfSpaceError(group, need, reclaimable);
  }
  return { evict, guaranteed };
}
