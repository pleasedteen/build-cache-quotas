export { Cache, openCache } from './cache.js';
export type {
  Artifact,
  CacheOptions,
  CacheStats,
  GroupStats,
  PutResult,
  ReclaimedEntry,
} from './cache.js';
export {
  CacheError,
  ConfigError,
  DigestMismatchError,
  isOutOfSpace,
  KeyConflictError,
  LockTimeoutError,
  OutOfSpaceError,
} from './errors.js';
export { metadataProbe } from './fsutil.js';
export { borrowedEntries, planEvictions } from './policy.js';
export type { CacheConfig, EntryMeta, UsageSnapshot } from './policy.js';
export type { RecoveryReport } from './recovery.js';
