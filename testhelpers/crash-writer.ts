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
 *   faultput <dir> <group> <key> <size> <fault>
 *       Open the cache with an injected fault and do one put. <fault>:
 *         trash-rename-kill: SIGKILL-style hard exit right after a victim
 *                            payload has been renamed into trash but before
 *                            its index entry is removed.
 *         trash-unlink-fail: every physical trash unlink fails; the put
 *                            itself still succeeds, the trash stays billed.
 *         staging-unlink-fail: the payload unlink of an aborted write
 *                            fails; the reservation must still be released.
 */
import { openCache } from '../src/index.js';
import { Readable } from 'node:stream';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { FaultHooks } from '../src/faults.js';

const isMain =
  typeof process.argv[1] === 'string' &&
  fileURLToPath(import.meta.url) === path.resolve(process.argv[1]);

/** Deterministic payload generator shared with the recovery tests. */
export function content(seed: string, size: number): Buffer {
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

function hooksFor(fault: string): FaultHooks {
  switch (fault) {
    case 'trash-rename-kill':
      return {
        afterTrashRename: async () => {
          console.log('TRASHED');
          // Hard exit: no finally blocks, exactly like SIGKILL.
          process.kill(process.pid, 'SIGKILL');
          // Give the signal a moment in case delivery is asynchronous.
          await sleep(60_000);
        },
      };
    case 'trash-unlink-fail':
      return {
        unlinkTrash: async () => {
          const err = new Error('injected trash unlink failure') as NodeJS.ErrnoException;
          err.code = 'EIO';
          throw err;
        },
      };
    case 'staging-unlink-fail':
      return {
        unlinkStaging: async () => {
          const err = new Error('injected staging unlink failure') as NodeJS.ErrnoException;
          err.code = 'EIO';
          throw err;
        },
      };
    default:
      throw new Error(`unknown fault ${fault}`);
  }
}

async function main(): Promise<void> {
  const [mode, dir, group, key] = process.argv.slice(2);
  if (!mode || !dir || !group || !key) {
    console.error('usage: crash-writer <mode> <dir> <group> <key> ...');
    process.exit(2);
  }

  if (mode === 'faultput') {
    // faultput <dir> <group> <key> <size> <fault>
    const size = Number(process.argv[6]);
    const fault = process.argv[7]!;
    const cache = await openCache({ dir, group, faults: hooksFor(fault) });
    await cache.put(key, content(key, size));
    console.log('COMMITTED');
    await cache.close();
    return;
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

  console.error(`unknown mode ${mode}`);
  process.exit(2);
}

if (isMain) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
