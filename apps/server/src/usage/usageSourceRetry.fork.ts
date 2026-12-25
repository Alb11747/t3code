import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";

// A 15-minute idle wait made an ~8-minute router blip on 2026-12-11 refuse account-named launches
// for 16 minutes. The idle loop also wakes this often (no read), so a failure recorded by any
// refresh shortens a wait already in progress.
export const USAGE_SOURCE_RETRY_MS = 30_000;
const MAX_RETRY_MS = 4 * 60_000;
// 30 s, 1, 2, 4, 4 and 4 minutes cover about 15 minutes of outage, then the idle interval. Counts
// are per source, so one that never reads cannot slow another hub's retries; they still advance on
// every refresh, so overlapping outages spend each other's fast retries sooner (keying on when a
// source started failing would fix that if it ever matters).
const MAX_FAST_RETRIES = 6;

/** How long after a refresh one source asks to be read again, given its consecutive failed reads. */
export function usageSourceRefreshDelay(failedReads: number, idleMs: number): number {
  if (failedReads <= 0 || failedReads > MAX_FAST_RETRIES) return idleMs;
  return Math.min(idleMs, MAX_RETRY_MS, USAGE_SOURCE_RETRY_MS * 2 ** (failedReads - 1));
}

/**
 * Consecutive failed reads per enabled source after a refresh. A failure is a hub outage or a
 * settings error alike; a good read, or a source no longer read, drops its count.
 */
export function nextFailedReads(
  previous: ReadonlyMap<string, number>,
  snapshots: ReadonlyArray<UsageLimitSourceSnapshot>,
): Map<string, number> {
  return new Map(
    snapshots
      .filter((source) => source.error !== undefined)
      .map((source) => [source.id, (previous.get(source.id) ?? 0) + 1]),
  );
}

/** The idle loop reads every source again when the soonest-due one asks. */
export const usageSourcesRefreshDelay = (
  failedReads: ReadonlyMap<string, number>,
  idleMs: number,
) =>
  Math.min(
    idleMs,
    ...[...failedReads.values()].map((count) => usageSourceRefreshDelay(count, idleMs)),
  );
