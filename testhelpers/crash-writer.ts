/**
 * Child-process helper for recovery tests. Not a test file itself.
 *
 * Modes:
 *   slowput <dir> <group> <key> <size> <chunkBytes> <chunkDelayMs>
 *       Open the cache and stream a put slowly, printing WRITING after the
 *       first chunk and COMMITTED at the end. The parent kills the process
 *       with SIGKILL mid-write.
 *   hold <dir> <group> <key>
 *       Open the cache, take a read lease on <key>, print HELD yes|no and
 *       stay alive until killed.
 *   confirm <dir> <group> <key>
 *       Open the cache, hold a lease on <key>, print CONFIRMED <hit> after
 *       confirm(), then keep the lease until killed. (exit <code>|release)
 *   getcorrupt <dir> <group> <key>
 *       Open the cache, take a lease on <key>, corrupt the leased payload
 *       on disk (same length), print CORRUPTED, then read it back and
 *       print RESULT hit|miss, keep the lease and stay alive.
 *   release <dir> <group> <key>
 *       Open the cache, take a lease on <key>, print HELD yes|no, release
 *       it again and print RELEASED. (For leased code paths without kill.)
 */
import { openCache } from '../src/index.js';
import { Readable } from 'node:stream';
import { createHash } from 'node:crypto';
import fs from 'node:fs';

function content(seed: string, size: number): Buffer {
  const out: Buffer[] = [];
  let remaining = size;
  for (let i = 0; remaining > 0; i++) {
    const block = createHash('sha256').update(`${seed}:${i}`).digest();
    out.push(block.subarray(0, Math.min(32, remaining)));
    remaining -= 32;
  }
  return Buffer.concat(out);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function main(): Promise<void> {
  const [mode, dir, group, key] = process.argv.slice(2);
  if (!mode || !dir || !group || !key) {
    console.error('usage: crash-writer <mode> <dir> <group> <key> ...');
    process.exit(2);
  }
  const cache = await openCache({ dir, group });

  if (mode === 'slowput') {
    const [size, chunkBytes, chunkDelayMs] = process.argv.slice(6).map(Number);
    const data = content(key, size!);
    const stream = Readable.from(
      (async function* () {
        let first = true;
        for (let off = 0; off < data.length; off += chunkBytes!) {
          yield data.subarray(off, off + chunkBytes!);
          if (first) {
            first = false;
            console.log('WRITING');
          }
          await sleep(chunkDelayMs!);
        }
      })(),
    );
    await cache.put(key, stream, { size: size! });
    console.log('COMMITTED');
    await cache.close();
    return;
  }

  if (mode === 'hold') {
    const artifact = await cache.get(key);
    console.log(`HELD ${artifact ? 'yes' : 'no'}`);
    // Keep the lease until killed.
    setInterval(() => {}, 1000);
    return;
  }

  if (mode === 'confirm') {
    const artifact = await cache.get(key);
    console.log(`HELD ${artifact ? 'yes' : 'no'}`);
    if (artifact) {
      try {
        await artifact.confirm();
        console.log('CONFIRMED yes');
      } catch (err) {
        console.log(`CONFIRMED no ${(err as Error & { code?: string }).code ?? 'error'}`);
      }
    } else {
      console.log('CONFIRMED no miss');
    }
    console.log('DONE');
    await cache.close();
    return;
  }

  if (mode === 'getcorrupt') {
    const artifact = await cache.get(key);
    console.log(`HELD ${artifact ? 'yes' : 'no'}`);
    if (!artifact) {
      console.log('CORRUPTED no');
      return;
    }
    const one = Buffer.alloc(1);
    const fd = fs.openSync(artifact.path, 'r+');
    fs.readSync(fd, one, 0, 1, 0);
    one[0] = one[0]! ^ 0xff;
    fs.writeSync(fd, one, 0, 1, 0);
    fs.closeSync(fd);
    console.log('CORRUPTED yes');
    let hit = false;
    try {
      await artifact.verify();
      hit = true;
    } catch {
      hit = false;
    }
    console.log(`RESULT ${hit ? 'hit' : 'miss'}`);
    // Keep the lease (and thus the old payload) alive until killed.
    setInterval(() => {}, 1000);
    return;
  }

  if (mode === 'release') {
    const artifact = await cache.get(key);
    console.log(`HELD ${artifact ? 'yes' : 'no'}`);
    if (artifact) await artifact.release();
    console.log('RELEASED');
    await cache.close();
    return;
  }

  console.error(`unknown mode ${mode}`);
  process.exit(2);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
