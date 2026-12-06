/**
 * Child-process helper for the online quota adjustment tests. Not a test
 * file itself; compiled to build/testhelpers/quota-ctl.js and forked with
 * an IPC channel.
 *
 * Modes:
 *   watch <dir> <group>
 *       Open the cache using the persisted config and stay alive, serving
 *       IPC requests:
 *         {id, op:'stats'}                       -> {id, ok, stats}
 *         {id, op:'put', key, size}             -> deterministic fixture-style put
 *         {id, op:'get', key}                   -> {id, ok, hit, size}
 *         {id, op:'hold', key} / 'release'      -> read leases
 *         {id, op:'close'}                      -> close and exit
 *       Emits {type:'ready', stats} once opened.
 *
 *   resize <dir> <group> <configJson> [freezePhase]
 *       Open the cache (persisted config unless the dir is fresh) and call
 *       cache.reconfigure(configJson). Prints:
 *         RESIZE_OK <json summary>   (then exits 0)
 *         RESIZE_ERR <code> <msg>   (then exits 1)
 *       With freezePhase = prepared|reclaimed|committed, the resize phase
 *       hook prints `AT_PHASE <phase>` and blocks forever INSIDE the
 *       transaction at that durable window, so the parent can SIGKILL the
 *       process to verify crash recovery (rollback or commit completion).
 */
import { createHash } from 'node:crypto';
import { openCache, type Artifact, type Cache } from '../src/index.js';

function artifact(seed: string, size: number): Buffer {
  const out: Buffer[] = [];
  let remaining = size;
  for (let i = 0; remaining > 0; i++) {
    const block = createHash('sha256').update(`${seed}:${i}`).digest();
    out.push(block.subarray(0, Math.min(32, remaining)));
    remaining -= 32;
  }
  return Buffer.concat(out);
}

interface IpcRequest {
  id: number;
  op: string;
  [k: string]: unknown;
}

function send(msg: unknown): void {
  if (process.send) process.send(msg);
}

async function runWatch(dir: string, group: string): Promise<void> {
  const cache: Cache = await openCache({ dir, group });
  const readyStats = await cache.stats();
  send({ type: 'ready', stats: readyStats });

  const held = new Map<string, Artifact>();

  process.on('message', (raw: unknown) => {
    const req = raw as IpcRequest;
    void (async () => {
      try {
        let result: Record<string, unknown> = {};
        switch (req.op) {
          case 'ping':
            result = { pong: true };
            break;
          case 'stats':
            result = { stats: await cache.stats() };
            break;
          case 'put': {
            const key = req['key'] as string;
            const size = req['size'] as number;
            const res = await cache.put(key, artifact(key, size));
            result = { digest: res.digest, size: res.size, alreadyCached: res.alreadyCached };
            break;
          }
          case 'get': {
            const key = req['key'] as string;
            const buf = await cache.getBuffer(key);
            result = { hit: buf !== null, size: buf?.length ?? 0 };
            break;
          }
          case 'hold': {
            const key = req['key'] as string;
            const artifactHandle = await cache.get(key);
            if (artifactHandle) held.set(key, artifactHandle);
            result = { found: artifactHandle !== null };
            break;
          }
          case 'release': {
            const key = req['key'] as string;
            const h = held.get(key);
            if (h) {
              await h.release();
              held.delete(key);
            }
            result = {};
            break;
          }
          case 'close':
            await cache.close();
            send({ id: req.id, ok: true });
            setTimeout(() => process.exit(0), 20);
            return;
          default:
            throw new Error(`unknown op ${req.op}`);
        }
        send({ id: req.id, ok: true, ...result });
      } catch (err) {
        const e = err as Error & { code?: string };
        send({ id: req.id, ok: false, code: e.code ?? 'E_UNKNOWN', message: e.message });
      }
    })();
  });
}

async function runResize(
  dir: string,
  group: string,
  configJson: string,
  freezePhase?: string,
): Promise<void> {
  const config = JSON.parse(configJson) as {
    totalBudget: number;
    guarantees: Record<string, number>;
  };
  const cache = await openCache({
    dir,
    group,
    onResizePhase: freezePhase
      ? async (phase) => {
          if (phase === freezePhase) {
            console.log(`AT_PHASE ${phase}`);
            // Freeze at this durable window until the parent SIGKILLs us.
            await new Promise<void>(() => {});
          }
        }
      : undefined,
  });
  try {
    const res = await cache.reconfigure(config);
    console.log(
      `RESIZE_OK ${JSON.stringify({
        changed: res.changed,
        totalBudget: res.config.totalBudget,
        guarantees: res.config.guarantees,
        requiredBytes: res.requiredBytes,
        freedBytes: res.freedBytes,
        reclaimed: res.reclaimed.map((e) => e.key),
      })}`,
    );
    await cache.close();
    process.exit(0);
  } catch (err) {
    const e = err as Error & { code?: string };
    console.log(`RESIZE_ERR ${e.code ?? 'E_UNKNOWN'} ${e.message}`);
    await cache.close().catch(() => undefined);
    process.exit(1);
  }
}

async function main(): Promise<void> {
  const [mode, dir, group, arg4, arg5] = process.argv.slice(2);
  if (!mode || !dir || !group) {
    console.error('usage: quota-ctl <watch|resize> <dir> <group> [configJson] [freezePhase]');
    process.exit(2);
  }
  if (mode === 'watch') {
    await runWatch(dir, group);
    return;
  }
  if (mode === 'resize') {
    if (!arg4) {
      console.error('resize mode requires a config JSON argument');
      process.exit(2);
    }
    await runResize(dir, group, arg4, arg5);
    return;
  }
  console.error(`unknown mode ${mode}`);
  process.exit(2);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
