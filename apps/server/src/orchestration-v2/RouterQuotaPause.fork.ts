import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderFailure,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";

import { MAX_OVERDUE_ARM_MS } from "./UsageLimitRecoveryWorker.ts";

export const DELEGATED_ROUTER_PAUSE_PREFIX = "message:delegated-router-quota-pause:";

export const ROUTER_WORK_QUOTA_PAUSE = "router_work_quota_pause";

export function routerWorkQuotaReset(failure: OrchestrationV2ProviderFailure | null | undefined) {
  return failure?.class === "usage_limit" &&
    failure.code === ROUTER_WORK_QUOTA_PAUSE &&
    failure.resetAt != null
    ? failure.resetAt
    : undefined;
}

export const routerWorkQuotaNotice = (resetAt: string) =>
  `is paused until ${resetAt} and will resume automatically.`;

/**
 * Whether a paused worker run still waits for limit recovery to resume it, so its parent's task
 * stays open. Once recovery can no longer resume it, the task ends with the failure instead.
 */
export const routerWorkQuotaPending = (
  run: OrchestrationV2Run,
  thread: Pick<OrchestrationV2AppThread, "limitRecovery" | "archivedAt" | "settledOverride">,
  turnItems: ReadonlyArray<OrchestrationV2TurnItem>,
  nowMs: number,
) => {
  if (run.status !== "failed") return false;
  const recovery = thread.limitRecovery?.runId === run.id ? thread.limitRecovery : undefined;
  // Limit recovery skips archived and settled threads.
  if (recovery?.autoResume === false || thread.archivedAt !== null) return false;
  if (thread.settledOverride === "settled") return false;
  const resetAt = routerWorkQuotaReset(latestRootProviderFailure(run, turnItems));
  if (resetAt === undefined) return false;
  // A server down this long past the reset never arms recovery.
  return recovery !== undefined || nowMs - Date.parse(resetAt) <= MAX_OVERDUE_ARM_MS;
};
