import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';

/**
 * Counts metadata records checked and directory enumerations performed
 * through this module. The cache is designed so that steady-state
 * operations (stats, write admission, reads) touch a small, bounded
 * number of metadata records no matter how many entries are cached;
 * this probe makes that property observable and testable. Payload bytes
 * (objects, staged payloads, trash contents) are data, not metadata,
 * and are not counted.
 */
export const metadataProbe = {
  /** Metadata records read (index entries, staging/lease/session/journal records, snapshots, ...). */
  recordReads: 0,
  /** Directory enumerations (readdir) over metadata directories. */
  dirListings: 0,
  reset(): void {
    this.recordReads = 0;
    this.dirListings = 0;
  },
  get total(): number {
    return this.recordReads + this.dirListings;
  },
  snapshot(): { recordReads: number; dirListings: number; total: number } {
    return { recordReads: this.recordReads, dirListings: this.dirListings, total: this.total };
  },
};

export async function ensureDir(dir: string): Promise<void> {
  await fs.mkdir(dir, { recursive: true });
}

export async function pathExists(p: string): Promise<boolean> {
  try {
    await fs.lstat(p);
    return true;
  } catch {
    return false;
  }
}

export async function unlinkQuiet(p: string): Promise<void> {
  try {
    await fs.unlink(p);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
  }
}

export async function rmrfQuiet(p: string): Promise<void> {
  await fs.rm(p, { recursive: true, force: true });
}

/** Write a file atomically: tmp file in the same directory, fsync, rename. */
export async function writeFileAtomic(filePath: string, data: string | Buffer): Promise<void> {
  const tmp = `${filePath}.tmp-${process.pid}-${Math.random().toString(36).slice(2)}`;
  const fh = await fs.open(tmp, 'w');
  try {
    await fh.writeFile(data);
    await fh.sync();
  } finally {
    await fh.close();
  }
  await fs.rename(tmp, filePath);
}

/** Existence check of a metadata record (counted by the probe). */
export async function metadataRecordExists(p: string): Promise<boolean> {
  metadataProbe.recordReads += 1;
  return pathExists(p);
}

export async function readJsonFile<T>(p: string): Promise<T | null> {
  metadataProbe.recordReads += 1;
  try {
    const raw = await fs.readFile(p, 'utf8');
    return JSON.parse(raw) as T;
  } catch {
    return null;
  }
}

export async function listDir(dir: string): Promise<string[]> {
  metadataProbe.dirListings += 1;
  try {
    return await fs.readdir(dir);
  } catch {
    return [];
  }
}

export function sha256OfBuffer(buf: Buffer): string {
  return createHash('sha256').update(buf).digest('hex');
}

export async function sha256OfFile(p: string): Promise<string> {
  const hash = createHash('sha256');
  await pipeline(createReadStream(p), async function* (source) {
    for await (const chunk of source) {
      hash.update(chunk as Buffer);
    }
  });
  return hash.digest('hex');
}

/**
 * Write a stream (or buffer) to a file, computing sha256 and byte count on
 * the fly. The file is fsynced before returning so a later rename is
 * durable.
 */
export async function writeStreaming(
  dest: string,
  data: Buffer | Readable,
): Promise<{ size: number; digest: string }> {
  const hash = createHash('sha256');
  let size = 0;
  const fh = await fs.open(dest, 'w');
  try {
    const countable = async function* (source: AsyncIterable<Buffer>) {
      for await (const chunk of source) {
        const buf = chunk as Buffer;
        hash.update(buf);
        size += buf.length;
        yield buf;
      }
    };
    const source: AsyncIterable<Buffer> = Buffer.isBuffer(data)
      ? (async function* () { yield data; })()
      : (data as AsyncIterable<Buffer>);
    await pipeline(Readable.from(countable(source)), async (src) => {
      for await (const chunk of src) {
        await fh.write(chunk as Buffer);
      }
    });
    await fh.sync();
  } finally {
    await fh.close();
  }
  return { size, digest: hash.digest('hex') };
}

/** Best-effort liveness check. EPERM means the process exists. */
export function isProcessAlive(pid: number): boolean {
  if (pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException).code === 'EPERM';
  }
}

export async function dirSizeBytes(dir: string): Promise<number> {
  let total = 0;
  for (const name of await listDir(dir)) {
    try {
      const st = await fs.stat(path.join(dir, name));
      if (st.isFile()) total += st.size;
    } catch {
      /* vanished mid-scan; fine */
    }
  }
  return total;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
