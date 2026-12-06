/**
 * Child-process helper for the scale test. Not a test file itself.
 *
 *   node perf-worker.js <dir> <group>
 *
 * Opens the cache, then serves commands over IPC, one at a time. Every
 * reply carries the number of metadata records and directory listings
 * the operation checked (via metadataProbe), so the parent can verify
 * that steady-state operations stay bounded no matter how many entries
 * the cache holds.
 *
 * Messages in : {id, op, ...}         ops: stats put get has hold releaseHeld slowput close
 * Messages out: {type:'ready', open:{probe, recovery}}
 *               {type:'progress', key}                 (slowput admitted, first chunk written)
 *               {id, ok:true, probe, ...result}
 *               {id, ok:false, code, message, probe}
 */
import { createHash } from 'node:crypto';
import { Readable } from 'node:stream';
import {
  metadataProbe,
  openCache,
  type Artifact,
  type Cache,
  type RecoveryReport,
} from '../src/index.js';

interface Request {
  id: number;
  op: string;
  [k: string]: unknown;
}

interface OpenReport {
  probe: { recordReads: number; dirListings: number; total: number };
  recovery: RecoveryReport | null;
}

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

function send(msg: unknown): void {
  if (process.send) process.send(msg);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function main(): Promise<void> {
  const [dir, group] = process.argv.slice(2);
  if (!dir || !group) {
    console.error('usage: perf-worker <dir> <group>');
    process.exit(2);
  }

  metadataProbe.reset();
  const cache: Cache = await openCache({ dir, group });
  const open: OpenReport = { probe: metadataProbe.snapshot(), recovery: cache.recoveryReport };
  send({ type: 'ready', open });

  let held: Artifact | null = null;

  async function handle(req: Request): Promise<Record<string, unknown>> {
    switch (req.op) {
      case 'stats':
        return { stats: await cache.stats() };
      case 'put': {
        const key = String(req.key);
        const result = await cache.put(key, content(key, Number(req.size)));
        return { result };
      }
      case 'get':
        return { hit: (await cache.getBuffer(String(req.key))) !== null };
      case 'has':
        return { present: await cache.has(String(req.key)) };
      case 'hold': {
        held = await cache.get(String(req.key));
        return { held: held !== null };
      }
      case 'releaseHeld': {
        if (held) await held.release();
        held = null;
        return {};
      }
      case 'slowput': {
        const key = String(req.key);
        const size = Number(req.size);
        const chunkBytes = Number(req.chunkBytes);
        const chunkDelayMs = Number(req.chunkDelayMs);
        const data = content(key, size);
        const stream = Readable.from(
          (async function* () {
            let first = true;
            for (let off = 0; off < data.length; off += chunkBytes) {
              yield data.subarray(off, off + chunkBytes);
              if (first) {
                first = false;
                send({ type: 'progress', key });
              }
              await sleep(chunkDelayMs);
            }
          })(),
        );
        const result = await cache.put(key, stream, { size });
        return { result };
      }
      case 'close': {
        await cache.close();
        setImmediate(() => process.exit(0));
        return {};
      }
      default:
        throw new Error(`unknown op ${req.op}`);
    }
  }

  process.on('message', (req: Request) => {
    void (async () => {
      metadataProbe.reset();
      try {
        const result = await handle(req);
        send({ id: req.id, ok: true, probe: metadataProbe.snapshot(), ...result });
      } catch (err) {
        const e = err as Error & { code?: string };
        send({
          id: req.id,
          ok: false,
          code: e.code ?? 'E_UNKNOWN',
          message: e.message,
          probe: metadataProbe.snapshot(),
        });
      }
    })();
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
