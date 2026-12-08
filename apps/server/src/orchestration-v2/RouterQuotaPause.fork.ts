import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderFailure,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";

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

export const routerWorkQuotaPending = (
  run: OrchestrationV2Run,
  thread: Pick<OrchestrationV2AppThread, "limitRecovery">,
  turnItems: ReadonlyArray<OrchestrationV2TurnItem>,
) =>
  run.status === "failed" &&
  !(thread.limitRecovery?.runId === run.id && !thread.limitRecovery.autoResume) &&
  routerWorkQuotaReset(latestRootProviderFailure(run, turnItems)) !== undefined;
