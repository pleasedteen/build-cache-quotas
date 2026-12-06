import path from 'node:path';
import {
  dirSizeBytes,
  listDir,
  readJsonFile,
  unlinkQuiet,
  writeFileAtomic,
} from './fsutil.js';
import { CacheLayout } from './layout.js';
import { EntryMeta, LeaseRecord, StagingRecord, UsageSnapshot } from './policy.js';

/**
 * Shared cache state, kept consistent across processes without rescanning
 * the entry index.
 *
 * The durable per-operation records (index entries, staging records,
 * lease files) remain on disk exactly as before — recovery inspects
 * them. On top of that, every mutation performed under the metadata
 * lock is also appended to `journal/` as one small record. Each process
 * holds an in-memory copy of the shared state and refreshes it — still
 * under the lock — by reading only the journal records appended since
 * its last operation, so a stats() call or a write admission checks a
 * handful of metadata records instead of every cached entry.
 *
 * When the journal grows past {@link JOURNAL_COMPACT_THRESHOLD} records,
 * the process holding the lock rewrites `state/snapshot.json` from its
 * in-memory state and deletes the covered journal files. A process
 * whose cursor falls behind a compaction (or that opens the cache)
 * reloads the snapshot — one record — and replays only the tail.
 *
 * All mutations are applied files-first, journal-last, and every journal
 * record is idempotent, so a crash anywhere inside a critical section
 * converges: recovery replays the cleanup of unfinished operations into
 * the journal, and readers repair the rare dangling entry on access.
 */
export type JournalRecord =
  | { v: 1; type: 'publish'; entry: EntryMeta }
  | { v: 1; type: 'drop'; keyHash: string }
  | { v: 1; type: 'access'; keyHash: string; lastAccess: number }
  | { v: 1; type: 'stage+'; id: string; group: string; size: number }
  | { v: 1; type: 'stage-'; id: string }
  | { v: 1; type: 'lease+'; id: string; keyHash: string }
  | { v: 1; type: 'lease-'; id: string }
  | { v: 1; type: 'trash'; bytes: number };

interface SnapshotFile {
  version: 1;
  /** Journal sequence number covered by this snapshot. */
  seq: number;
  trashBytes: number;
  entries: EntryMeta[];
  staging: { id: string; group: string; size: number }[];
  leases: { id: string; keyHash: string }[];
}

/** Journal length that triggers compaction into the snapshot. */
export const JOURNAL_COMPACT_THRESHOLD = 256;

/** Concurrent reads used by the (one-time) full scan fallback. */
const SCAN_BATCH = 256;

const SEQ_WIDTH = 20;

function seqName(seq: number): string {
  return `${String(seq).padStart(SEQ_WIDTH, '0')}.json`;
}

function seqOf(name: string): number | null {
  if (!name.endsWith('.json')) return null;
  const n = Number(name.slice(0, -'.json'.length));
  return Number.isSafeInteger(n) && n >= 1 ? n : null;
}

export class SharedStateStore {
  private readonly entries = new Map<string, EntryMeta>();
  private readonly staging = new Map<string, { group: string; size: number }>();
  private readonly leases = new Map<string, string>(); // leaseId -> keyHash
  private trashBytes = 0;
  /** Sequence number of the last journal record applied. */
  private cursor = 0;
  /** Sequence number covered by the snapshot this state was built from. */
  private snapshotSeq = 0;

  constructor(private readonly layout: CacheLayout) {}

  getEntry(keyHash: string): EntryMeta | undefined {
    return this.entries.get(keyHash);
  }

  /** A view of the shared state in the shape the quota policy consumes. */
  toUsageSnapshot(): UsageSnapshot {
    const stagingBytes = new Map<string, number>();
    for (const s of this.staging.values()) {
      stagingBytes.set(s.group, (stagingBytes.get(s.group) ?? 0) + s.size);
    }
    return {
      entries: [...this.entries.values()],
      stagingBytes,
      trashBytes: this.trashBytes,
      leased: new Set(this.leases.values()),
    };
  }

  /**
   * Initial load, called once when the cache is opened (under the lock):
   * snapshot + journal tail when a snapshot exists, otherwise a one-time
   * full scan that is immediately compacted into a snapshot so later
   * opens stay cheap.
   */
  async load(): Promise<void> {
    const snap = await readJsonFile<SnapshotFile>(this.layout.snapshotPath);
    if (snap && snap.version === 1) {
      this.installSnapshot(snap);
      await this.catchUp();
      return;
    }
    await this.fullScan();
    // Mutations are written to their records before they are journaled,
    // so the scan already reflects every record currently in the journal.
    for (const seq of await this.journalSeqs()) this.cursor = Math.max(this.cursor, seq);
    this.snapshotSeq = this.cursor;
    await this.writeSnapshot();
  }

  /**
   * Apply every journal record not yet seen. Runs under the metadata
   * lock at the start of each operation, so the state a decision is
   * based on is exactly as fresh as the lock itself.
   */
  async catchUp(): Promise<void> {
    const seqs = await this.journalSeqs();
    if (seqs.length === 0) return;
    const minAvailable = seqs[0]!;
    if (minAvailable > this.cursor + 1) {
      // Compaction removed records we have not applied: resync.
      const snap = await readJsonFile<SnapshotFile>(this.layout.snapshotPath);
      if (snap && snap.version === 1 && snap.seq >= minAvailable - 1) {
        this.installSnapshot(snap);
      } else {
        // Should not happen; rebuild from the durable records directly.
        await this.fullScan();
        this.cursor = seqs[seqs.length - 1]!;
        this.snapshotSeq = this.cursor;
        await this.writeSnapshot();
        return;
      }
    }
    for (const seq of seqs) {
      if (seq <= this.cursor) continue;
      const rec = await readJsonFile<JournalRecord>(
        path.join(this.layout.journalDir, seqName(seq)),
      );
      // Records are written atomically; a missing/corrupt one is skipped
      // rather than blocking every future catch-up.
      if (rec && rec.v === 1) this.apply(rec);
      this.cursor = seq;
    }
  }

  /** Append one mutation record (under the lock) and apply it locally. */
  async append(rec: JournalRecord): Promise<void> {
    const seq = this.cursor + 1;
    await writeFileAtomic(
      path.join(this.layout.journalDir, seqName(seq)),
      JSON.stringify(rec),
    );
    this.apply(rec);
    this.cursor = seq;
  }

  /** Compact the journal into the snapshot once it grows past the threshold. */
  async maybeCompact(): Promise<void> {
    if (this.cursor - this.snapshotSeq < JOURNAL_COMPACT_THRESHOLD) return;
    await this.writeSnapshot();
    for (let seq = 1; seq <= this.cursor; seq++) {
      await unlinkQuiet(path.join(this.layout.journalDir, seqName(seq)));
    }
    this.snapshotSeq = this.cursor;
  }

  // ------------------------------------------------------------------

  private apply(rec: JournalRecord): void {
    switch (rec.type) {
      case 'publish':
        this.entries.set(rec.entry.keyHash, rec.entry);
        break;
      case 'drop':
        this.entries.delete(rec.keyHash);
        break;
      case 'access': {
        const e = this.entries.get(rec.keyHash);
        if (e) e.lastAccess = rec.lastAccess;
        break;
      }
      case 'stage+':
        this.staging.set(rec.id, { group: rec.group, size: rec.size });
        break;
      case 'stage-':
        this.staging.delete(rec.id);
        break;
      case 'lease+':
        this.leases.set(rec.id, rec.keyHash);
        break;
      case 'lease-':
        this.leases.delete(rec.id);
        break;
      case 'trash':
        this.trashBytes = rec.bytes;
        break;
    }
  }

  private async journalSeqs(): Promise<number[]> {
    const seqs: number[] = [];
    for (const name of await listDir(this.layout.journalDir)) {
      const seq = seqOf(name);
      if (seq !== null) seqs.push(seq);
    }
    return seqs.sort((a, b) => a - b);
  }

  private installSnapshot(snap: SnapshotFile): void {
    this.entries.clear();
    for (const e of snap.entries) this.entries.set(e.keyHash, e);
    this.staging.clear();
    for (const s of snap.staging) this.staging.set(s.id, { group: s.group, size: s.size });
    this.leases.clear();
    for (const l of snap.leases) this.leases.set(l.id, l.keyHash);
    this.trashBytes = snap.trashBytes;
    this.cursor = snap.seq;
    this.snapshotSeq = snap.seq;
  }

  private async writeSnapshot(): Promise<void> {
    const snap: SnapshotFile = {
      version: 1,
      seq: this.cursor,
      trashBytes: this.trashBytes,
      entries: [...this.entries.values()],
      staging: [...this.staging.entries()].map(([id, s]) => ({ id, ...s })),
      leases: [...this.leases.entries()].map(([id, keyHash]) => ({ id, keyHash })),
    };
    await writeFileAtomic(this.layout.snapshotPath, JSON.stringify(snap));
  }

  /**
   * One-time rebuild from the durable per-operation records. Only used
   * when no usable snapshot exists (a directory populated externally or
   * by an older version); the result is immediately snapshotted.
   */
  private async fullScan(): Promise<void> {
    this.entries.clear();
    const indexNames = (await listDir(this.layout.indexDir)).filter((n) => n.endsWith('.json'));
    for (let i = 0; i < indexNames.length; i += SCAN_BATCH) {
      const batch = await Promise.all(
        indexNames
          .slice(i, i + SCAN_BATCH)
          .map((name) => readJsonFile<EntryMeta>(path.join(this.layout.indexDir, name))),
      );
      for (const meta of batch) {
        if (meta) this.entries.set(meta.keyHash, meta);
      }
    }

    this.staging.clear();
    for (const sessionDir of await listDir(this.layout.stagingDir)) {
      const dir = path.join(this.layout.stagingDir, sessionDir);
      for (const name of await listDir(dir)) {
        if (!name.endsWith('.json')) continue;
        const rec = await readJsonFile<StagingRecord>(path.join(dir, name));
        if (rec) {
          this.staging.set(`${sessionDir}/${name.slice(0, -'.json'.length)}`, {
            group: rec.group,
            size: rec.size,
          });
        }
      }
    }

    this.leases.clear();
    for (const sessionDir of await listDir(this.layout.leasesDir)) {
      const dir = path.join(this.layout.leasesDir, sessionDir);
      for (const name of await listDir(dir)) {
        if (!name.endsWith('.json')) continue;
        const rec = await readJsonFile<LeaseRecord>(path.join(dir, name));
        if (rec) this.leases.set(`${sessionDir}/${name.slice(0, -'.json'.length)}`, rec.keyHash);
      }
    }

    this.trashBytes = await dirSizeBytes(this.layout.trashDir);
  }
}
