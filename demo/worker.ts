/**
 * Demo worker: a standalone cache client process. The orchestrator drives
 * it over IPC; each worker is an independent process with its own cache
 * session, exactly like two build systems sharing one cache directory.
 *
 *   node worker.js --dir <cacheDir> --group <group> [--config <json>]
 *
 * Requests : {id, op, ...}        Replies: {id, ok, ...} / {id, ok:false, code, message}
 * Ops      : put get has hold readHeld release slowput stats reconfigure close
 * Progress : {type:'progress', key, written}  (during slowput)
 */
import { openCache, type Artifact, type Cache } from '../src/index.js';
import { Readable } from 'node:stream';
import { makeArtifact } from './artifact.js';

interface Request {
  id: number;
  op: string;
  [k: string]: unknown;
}

function arg(flag: string): string | undefined {
  const i = process.argv.indexOf(flag);
  return i >= 0 ? process.argv[i + 1] : undefined;
}

function send(msg: unknown): void {
  if (process.send) process.send(msg);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function main(): Promise<void> {
  const dir = arg('--dir');
  const group = arg('--group');
  const configJson = arg('--config');
  if (!dir || !group) {
    console.error('worker: --dir and --group are required');
    process.exit(2);
  }
  const cache: Cache = await openCache({
    dir,
    group,
    config: configJson ? JSON.parse(configJson) : undefined,
  });
  const held = new Map<string, Artifact>();
  send({ type: 'ready' });

  process.on('message', (req: Request) => {
    void (async () => {
      try {
        const result = await handle(cache, held, req);
        send({ id: req.id, ok: true, ...result });
      } catch (err) {
        const e = err as Error & { code?: string };
        send({ id: req.id, ok: false, code: e.code ?? 'E_UNKNOWN', message: e.message });
      }
    })();
  });
}

async function handle(
  cache: Cache,
  held: Map<string, Artifact>,
  req: Request,
): Promise<Record<string, unknown>> {
  switch (req.op) {
    case 'put': {
      const key = req['key'] as string;
      const size = req['size'] as number;
      const res = await cache.put(key, makeArtifact(key, size));
      return { digest: res.digest, alreadyCached: res.alreadyCached };
    }
    case 'get': {
      const key = req['key'] as string;
      const buf = await cache.getBuffer(key);
      if (!buf) return { hit: false };
      const expected = makeArtifact(key, buf.length);
      return { hit: true, size: buf.length, intact: buf.equals(expected) };
    }
    case 'has': {
      const key = req['key'] as string;
      return { present: await cache.has(key) };
    }
    case 'hold': {
      const key = req['key'] as string;
      const artifact = await cache.get(key);
      if (!artifact) return { found: false };
      held.set(key, artifact);
      return { found: true };
    }
    case 'readHeld': {
      const key = req['key'] as string;
      const artifact = held.get(key);
      if (!artifact) return { found: false };
      const buf = await artifact.read();
      return { found: true, intact: buf.equals(makeArtifact(key, buf.length)) };
    }
    case 'release': {
      const key = req['key'] as string;
      const artifact = held.get(key);
      if (artifact) {
        await artifact.release();
        held.delete(key);
      }
      return {};
    }
    case 'slowput': {
      const key = req['key'] as string;
      const size = req['size'] as number;
      const chunkBytes = req['chunkBytes'] as number;
      const chunkMs = req['chunkMs'] as number;
      const data = makeArtifact(key, size);
      let written = 0;
      const stream = Readable.from(
        (async function* () {
          for (let off = 0; off < data.length; off += chunkBytes) {
            const chunk = data.subarray(off, off + chunkBytes);
            written += chunk.length;
            send({ type: 'progress', key, written });
            yield chunk;
            await sleep(chunkMs);
          }
        })(),
      );
      const res = await cache.put(key, stream, { size });
      return { digest: res.digest };
    }
    case 'stats': {
      return { stats: await cache.stats() };
    }
    case 'reconfigure': {
      const config = req['config'] as { totalBudget: number; guarantees: Record<string, number> };
      const res = await cache.reconfigure(config);
      return {
        changed: res.changed,
        config: res.config,
        requiredBytes: res.requiredBytes,
        freedBytes: res.freedBytes,
        reclaimed: res.reclaimed.map((e) => e.key),
      };
    }
    case 'close': {
      await cache.close();
      return {};
    }
    default:
      throw new Error(`unknown op ${req.op}`);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
