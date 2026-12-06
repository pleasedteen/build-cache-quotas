import { OutOfSpaceError } from './errors.js';

/** Metadata of one published (immutable) cache entry. */
export interface EntryMeta {
  key: string;
  keyHash: string;
  group: string;
  size: number;
  digest: string;
  createdAt: number;
  /** Last successful access: publish or digest-verified read. */
  lastAccess: number;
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
  /** Reclaimed payloads not yet unlinked (global, budgeted). */
  trashBytes: number;
  /** keyHashes currently pinned by a read lease. */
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
 *  - Trash payloads still occupy budget but are *not* reclaimable here:
 *    their physical delete already failed or is in flight, so evicting
 *    entries cannot free those bytes. The write has to fit into
 *    `totalBudget - trash` using entry reclamation alone; otherwise the
 *    caller gets OutOfSpaceError and nothing is reclaimed.
 *  - If every reclaimable candidate still does not free enough space, the
 *    caller must be able to see that: an OutOfSpaceError is thrown and
 *    nothing is reclaimed.
 */
export function planEvictions(
  snapshot: UsageSnapshot,
  config: CacheConfig,
  group: string,
  size: number,
): EvictionPlan {
  const guarantee = config.guarantees[group];
  if (guarantee === undefined) {
    throw new Error(`unknown cache group "${group}"`);
  }

  let entryBytes = 0;
  for (const e of snapshot.entries) entryBytes += e.size;
  let stagingBytes = 0;
  for (const b of snapshot.stagingBytes.values()) stagingBytes += b;

  // Trash payloads are still on disk and their physical delete already
  // failed or is in flight; this admission cannot shrink trash. The write
  // therefore has to fit entirely within `budget - trash`, making room by
  // reclaiming live entries only. `need` is the number of live-entry
  // bytes that must be reclaimed; if fewer are reclaimable the write gets
  // OutOfSpaceError and nothing is touched.
  const need = entryBytes + stagingBytes + size - (config.totalBudget - snapshot.trashBytes);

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

  const evict: EntryMeta[] = [];
  let freed = 0;
  for (const c of candidates) {
    if (freed >= need) break;
    if (snapshot.leased.has(c.keyHash)) continue; // pinned by an active reader
    evict.push(c);
    freed += c.size;
  }
  if (freed < need) {
    let reclaimable = 0;
    for (const c of candidates) {
      if (!snapshot.leased.has(c.keyHash)) reclaimable += c.size;
    }
    throw new OutOfSpaceError(group, Math.max(0, need), reclaimable);
  }
  return { evict, guaranteed };
}
