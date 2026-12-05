import { createHash } from 'node:crypto';

/**
 * Deterministic stand-in for a build output: the same key always yields
 * the same bytes, so readers can verify what they fetched. Block i is
 * sha256("demo-artifact:<key>:<i>").
 */
export function makeArtifact(key: string, size: number): Buffer {
  const out: Buffer[] = [];
  let remaining = size;
  for (let i = 0; remaining > 0; i++) {
    const block = createHash('sha256').update(`demo-artifact:${key}:${i}`).digest();
    out.push(block.subarray(0, Math.min(32, remaining)));
    remaining -= 32;
  }
  return Buffer.concat(out);
}

export function fmtBytes(n: number): string {
  if (n % (1024 * 1024) === 0) return `${n / (1024 * 1024)} MiB`;
  if (n % 1024 === 0) return `${n / 1024} KiB`;
  return `${n} B`;
}
