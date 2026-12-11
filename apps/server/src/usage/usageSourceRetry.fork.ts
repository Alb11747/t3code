import type { UsageLimitSourceSnapshot } from "@t3tools/contracts";

// A failed read retries from this, doubling up to the idle interval: a 15-minute wait made an
// ~8-minute router blip on 2026-12-11 refuse account-named launches for 16 minutes. The idle loop
// also wakes this often (no read) so a failure from any refresh shortens a wait in progress.
export const USAGE_SOURCE_RETRY_MS = 30_000;

/** How long after a refresh the idle loop reads again, given consecutive failed refreshes. */
export function usageSourceRefreshDelay(failedRefreshes: number, idleMs: number): number {
  if (failedRefreshes <= 0) return idleMs;
  return Math.min(idleMs, USAGE_SOURCE_RETRY_MS * 2 ** (failedRefreshes - 1));
}

/** A refresh failed when any enabled source could not be read (the hub reported an error). */
export const hasFailedSourceRead = (snapshots: ReadonlyArray<UsageLimitSourceSnapshot>) =>
  snapshots.some((source) => source.error !== undefined);
