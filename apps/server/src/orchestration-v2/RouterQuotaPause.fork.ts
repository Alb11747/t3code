import { canRunRefusedNow, ROUTER_WORK_QUOTA_PAUSE } from "@t3tools/contracts/claudeKeepWarm.fork";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderFailure,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ProviderAdapterEvent } from "@t3tools/provider-core/server/ProviderAdapter";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";

import { MAX_OVERDUE_ARM_MS } from "./usageLimitRecovery.ts";

export { ROUTER_WORK_QUOTA_PAUSE };
export { DELEGATED_ROUTER_PAUSE_PREFIX } from "./HoldNotice.fork.ts";

export function routerWorkQuotaReset(failure: OrchestrationV2ProviderFailure | null | undefined) {
  return failure?.class === "usage_limit" &&
    failure.code === ROUTER_WORK_QUOTA_PAUSE &&
    failure.resetAt != null
    ? failure.resetAt
    : undefined;
}

/**
 * Whether the quota router refused this one Claude request, or held it until someone paused the
 * thread. For Claude only its plugin leads to these codes. Codex shares `quota_admission_limited`,
 * but its holds also protect funding. A hub gives its own reset only once every account is spent,
 * which is no longer about this one request.
 */
export function claudeRouterRefusal(
  event: ProviderAdapterEvent,
  hubReset: string | null | undefined,
) {
  return (
    !hubReset &&
    event.type === "turn.terminal" &&
    event.driver === "claudeAgent" &&
    (event.failure?.code === ROUTER_WORK_QUOTA_PAUSE ||
      event.failure?.code === "quota_admission_limited" ||
      event.failure?.code === "keep_warm_paused")
  );
}

// The router marks no hold on this error yet, so it is a usage-limit error (router rule terms):
// not "held", and not "paused", which names a pause the user made.
export const routerWorkQuotaNotice = (
  failure: OrchestrationV2ProviderFailure,
  resetAt: string,
  /** Undefined for a reader in a linked environment, where this ID names no thread. */
  threadId: ThreadId | undefined,
) =>
  `hit a usage limit that resets at ${resetAt}, and resumes automatically then.${
    threadId !== undefined && canRunRefusedNow(failure.code, failure.message)
      ? ` The router keeps that quota in reserve. If the work cannot wait, run it now with t3_thread_stall_action { threadId: ${JSON.stringify(threadId)}, action: "release" }.`
      : ""
  }`;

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
