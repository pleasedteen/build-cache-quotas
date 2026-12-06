import { ConfigError, OutOfSpaceError, QuotaResizeError } from './errors.js';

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

/** The user-supplied shape of an online quota adjustment (version is added). */
export interface QuotaAdjustment {
  totalBudget: number;
  guarantees: Record<string, number>;
}

/** Validate a budget/guarantee configuration: positive budget, >= 0 floors,
 *  and the guarantees of all groups summing exactly to the total budget. */
export function validateCacheConfig(config: QuotaAdjustment | CacheConfig): asserts config is CacheConfig {
  if (!(config.totalBudget > 0)) {
    throw new ConfigError(`totalBudget must be positive, got ${config.totalBudget}`);
  }
  const groups = Object.keys(config.guarantees ?? {});
  if (groups.length === 0) throw new ConfigError('at least one group guarantee is required');
  let sum = 0;
  for (const g of groups) {
    const v = config.guarantees[g];
    if (typeof v !== 'number' || !(v >= 0)) {
      throw new ConfigError(`guarantee for group "${g}" must be a number >= 0, got ${String(v)}`);
    }
    sum += v;
  }
  if (sum !== config.totalBudget) {
    throw new ConfigError(
      `group guarantees must sum to the total budget: ${sum} !== ${config.totalBudget}`,
    );
  }
}

/** Structural equality of two persisted configs (version included). */
export function sameConfig(a: CacheConfig, b: CacheConfig): boolean {
  if (a.version !== b.version || a.totalBudget !== b.totalBudget) return false;
  const ag = Object.keys(a.guarantees);
  const bg = Object.keys(b.guarantees);
  if (ag.length !== bg.length) return false;
  return bg.every((g) => a.guarantees[g] === b.guarantees[g]);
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

  let used = snapshot.trashBytes;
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
    throw new OutOfSpaceError(group, need, reclaimable);
  }
  return { evict, guaranteed };
}

// ---------------------------------------------------------------------------
// Online quota adjustment (reconfigure)
// ---------------------------------------------------------------------------

export interface ResizePlan {
  /** Config currently persisted before the adjustment. */
  oldConfig: CacheConfig;
  /** Requested new config (already validated). */
  newConfig: CacheConfig;
  /** Total budgeted occupancy observed for the decision. */
  usedBytes: number;
  /** Whole-entry bytes that must be released so occupancy fits the new budget. */
  requiredBytes: number;
  /**
   * Every entry inside the borrow range newly demarcated by the NEW
   * guarantees: per group its coldest whole entries beyond that group's
   * new floor, merged and sorted globally coldest-first.
   */
  candidates: EntryMeta[];
  /** The prefix of candidates selected for reclamation (leased skipped). */
  evict: EntryMeta[];
  /** Bytes of the selected eviction set. */
  freedBytes: number;
  /** Bytes of all candidates not pinned by an active read lease. */
  reclaimableBytes: number;
}

/**
 * Plan an online quota adjustment.
 *
 * The total budget and all group guarantees change in one atomic switch.
 * For a scale-down the ONLY entries eligible for reclamation are the ones
 * in the borrow range defined by the NEW guarantees
 * (`borrowedEntries(entries, group, newGuarantee[group])`), reclaimed as
 * whole entries in coldest-successful-access order; entries with active
 * read leases are skipped.
 *
 * Occupancy is counted exactly like write admission: published objects +
 * admitted in-flight write reservations (per group) + pending-cleanup
 * trash. The required release is `max(0, used - newTotalBudget)`.
 *
 * If the non-leased new-borrow candidates cannot cover the requirement, a
 * `QuotaResizeError` (code `E_CACHE_NOSPC`) is thrown and the caller must
 * not mutate anything: the old quota and all published entries survive.
 */
export function planResize(
  snapshot: UsageSnapshot,
  oldConfig: CacheConfig,
  newConfig: CacheConfig,
): ResizePlan {
  const candidates: EntryMeta[] = [];
  for (const group of Object.keys(newConfig.guarantees)) {
    candidates.push(...borrowedEntries(snapshot.entries, group, newConfig.guarantees[group]!));
  }
  // Global coldest-first within the newly demarcated borrow range.
  candidates.sort(byColdest);

  let used = snapshot.trashBytes;
  for (const e of snapshot.entries) used += e.size;
  for (const b of snapshot.stagingBytes.values()) used += b;

  const requiredBytes = Math.max(0, used - newConfig.totalBudget);

  let reclaimableBytes = 0;
  for (const c of candidates) {
    if (!snapshot.leased.has(c.keyHash)) reclaimableBytes += c.size;
  }

  const evict: EntryMeta[] = [];
  let freedBytes = 0;
  for (const c of candidates) {
    if (freedBytes >= requiredBytes) break;
    if (snapshot.leased.has(c.keyHash)) continue; // pinned by an active reader
    evict.push(c);
    freedBytes += c.size;
  }

  if (freedBytes < requiredBytes) {
    throw new QuotaResizeError(requiredBytes, reclaimableBytes, oldConfig, newConfig);
  }

  return {
    oldConfig,
    newConfig,
    usedBytes: used,
    requiredBytes,
    candidates,
    evict,
    freedBytes,
    reclaimableBytes,
  };
}
