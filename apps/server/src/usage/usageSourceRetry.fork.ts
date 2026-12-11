import type { UsageLimitSourceSnapshot } from "@t3tools/contracts";

// A 15-minute idle wait made an ~8-minute router blip on 2026-12-11 refuse account-named launches
// for 16 minutes. The idle loop also wakes this often (no read), so a failure recorded by any
// refresh shortens a wait already in progress.
export const USAGE_SOURCE_RETRY_MS = 30_000;
const MAX_RETRY_MS = 4 * 60_000;
// 30 s, 1, 2, 4, 4 and 4 minutes cover about 15 minutes of outage; after that, including a source
// whose settings are wrong, reads fall back to the idle interval. The count spans all sources, so
// one source that never reads keeps a later outage elsewhere on the idle interval.
const MAX_FAST_RETRIES = 6;

/** How long after a refresh the idle loop reads again, given consecutive failed refreshes. */
export function usageSourceRefreshDelay(failedRefreshes: number, idleMs: number): number {
  if (failedRefreshes <= 0 || failedRefreshes > MAX_FAST_RETRIES) return idleMs;
  return Math.min(idleMs, MAX_RETRY_MS, USAGE_SOURCE_RETRY_MS * 2 ** (failedRefreshes - 1));
}

/** Any enabled source whose read failed, a hub outage or a settings error alike. */
export const hasFailedSourceRead = (snapshots: ReadonlyArray<UsageLimitSourceSnapshot>) =>
  snapshots.some((source) => source.error !== undefined);
