export { Cache, openCache } from './cache.js';
export type {
  Artifact,
  CacheOptions,
  CacheStats,
  GroupStats,
  PutResult,
  ReconfigureResult,
  ResizePhase,
} from './cache.js';
export {
  CacheError,
  ConfigError,
  DigestMismatchError,
  isOutOfSpace,
  KeyConflictError,
  LockTimeoutError,
  OutOfSpaceError,
  QuotaResizeError,
} from './errors.js';
export {
  borrowedEntries,
  planEvictions,
  planResize,
  sameConfig,
  validateCacheConfig,
} from './policy.js';
export type {
  CacheConfig,
  EntryMeta,
  QuotaAdjustment,
  ResizePlan,
  StagingRecord,
  UsageSnapshot,
} from './policy.js';
export { recoverResizeTransactions } from './resize.js';
export type { ResizeTxn, ResizeStep } from './resize.js';
