import { readFileSync } from 'node:fs';
import { isProcessAlive } from './fsutil.js';

/**
 * Process incarnation identity.
 *
 * A pid is only a number: the kernel recycles pids, so a session or lock
 * record that stores just `pid` cannot tell a dead owner from an unrelated
 * process that later inherited the same pid. On Linux the process start
 * time (`/proc/<pid>/stat` field 22, in clock ticks since boot) changes
 * for every new process, so `pid + startTime` identifies one incarnation.
 *
 * A SIGSTOPped (paused) process keeps the same pid and the same start
 * time, so it is still recognised as the live owner it is.
 *
 * Returns `null` when the start time cannot be read (non-Linux, or /proc
 * unavailable); callers then fall back to plain pid liveness.
 */
export function processStartTime(pid: number): number | null {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
    // comm (field 2) may contain spaces and parentheses; parse from the
    // last ')' onwards. The first token after ')' is stat field 3 (state),
    // so stat field 22 (starttime) is at index 22 - 3 = 19.
    const closeParen = stat.lastIndexOf(')');
    if (closeParen < 0) return null;
    const fields = stat.slice(closeParen + 2).trim().split(/\s+/);
    const start = Number(fields[19]);
    return Number.isFinite(start) ? start : null;
  } catch {
    return null;
  }
}

/**
 * Whether `pid` currently refers to the same process incarnation that was
 * recorded with `recordedStart`. Missing incarnation data on either side
 * degrades to plain pid liveness (best effort, matching the documented
 * pid-based crash detection).
 */
export function isSameProcess(pid: number, recordedStart: number | null | undefined): boolean {
  if (!isProcessAlive(pid)) return false;
  if (recordedStart === null || recordedStart === undefined) return true;
  const currentStart = processStartTime(pid);
  if (currentStart === null) return true;
  return currentStart === recordedStart;
}
