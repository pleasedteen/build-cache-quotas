/**
 * Error types exposed by the cache. Every error carries a stable `code`
 * so callers can programmatically identify the failure mode.
 */
import type { CacheConfig } from './policy.js';

export class CacheError extends Error {
  readonly code: string;
  constructor(code: string, message: string) {
    super(message);
    this.name = new.target.name;
    this.code = code;
  }
}

/**
 * Raised when a write cannot be admitted because reclaiming every
 * reclaimable entry still would not free enough space. Callers can
 * identify it via `err instanceof OutOfSpaceError` or
 * `err.code === 'E_CACHE_NOSPC'`.
 */
export class OutOfSpaceError extends CacheError {
  readonly group: string;
  readonly requiredBytes: number;
  readonly reclaimableBytes: number;
  constructor(
    group: string,
    requiredBytes: number,
    reclaimableBytes: number,
    message?: string,
  ) {
    super(
      'E_CACHE_NOSPC',
      message ??
        `cache out of space for group "${group}": need ${requiredBytes} more bytes, ` +
          `but only ${reclaimableBytes} bytes are reclaimable`,
    );
    this.group = group;
    this.requiredBytes = requiredBytes;
    this.reclaimableBytes = reclaimableBytes;
  }
}

/**
 * Raised by an online quota adjustment (`Cache.reconfigure`) when the
 * scale-down cannot free enough space using ONLY the whole entries in the
 * borrow range newly demarcated by the new guarantees (active read leases
 * skipped), after counting admitted write reservations and pending-cleanup
 * trash. The old config and every published entry are left untouched.
 *
 * It stays an `OutOfSpaceError` with code `E_CACHE_NOSPC`, so the usual
 * `isOutOfSpace(err)` check applies; `oldConfig`/`newConfig` and the byte
 * counts give callers the resize-specific detail.
 */
export class QuotaResizeError extends OutOfSpaceError {
  readonly oldConfig: CacheConfig;
  readonly newConfig: CacheConfig;
  constructor(
    requiredBytes: number,
    reclaimableBytes: number,
    oldConfig: CacheConfig,
    newConfig: CacheConfig,
  ) {
    super(
      'reconfigure',
      requiredBytes,
      reclaimableBytes,
      `online quota adjustment rejected: new total budget ${newConfig.totalBudget} bytes ` +
        `needs ${requiredBytes} bytes reclaimed after accounting for published objects, ` +
        `write reservations and trash, but the new guarantee-borrow range only offers ` +
        `${reclaimableBytes} reclaimable bytes (leased entries skipped); old quota kept`,
    );
    this.name = 'QuotaResizeError';
    this.oldConfig = oldConfig;
    this.newConfig = newConfig;
  }
}

/** Same key was published with different content (artifacts are immutable). */
export class KeyConflictError extends CacheError {
  constructor(key: string) {
    super('E_CACHE_CONFLICT', `key "${key}" already published with different content`);
  }
}

/** Content read back from the cache does not match the recorded digest. */
export class DigestMismatchError extends CacheError {
  constructor(key: string) {
    super('E_CACHE_DIGEST', `digest mismatch for key "${key}"; entry treated as corrupt`);
  }
}

/** Cache directory configuration is missing, invalid or inconsistent. */
export class ConfigError extends CacheError {
  constructor(message: string) {
    super('E_CACHE_CONFIG', message);
  }
}

/** The cache-wide metadata lock could not be acquired in time. */
export class LockTimeoutError extends CacheError {
  constructor(message: string) {
    super('E_CACHE_LOCKED', message);
  }
}

export function isOutOfSpace(err: unknown): err is OutOfSpaceError {
  return err instanceof OutOfSpaceError ||
    (err instanceof Error && (err as CacheError).code === 'E_CACHE_NOSPC');
}
