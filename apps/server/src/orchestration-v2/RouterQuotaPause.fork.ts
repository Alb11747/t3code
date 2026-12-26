import { canRunRefusedNow, ROUTER_WORK_QUOTA_PAUSE } from "@t3tools/contracts/claudeKeepWarm.fork";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderFailure,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { CommandId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
  type ThreadAccountChoice,
} from "@t3tools/contracts/threadAccount.fork";
import type { ProviderAdapterEvent } from "@t3tools/provider-core/server/ProviderAdapter";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";

import * as DateTime from "effect/DateTime";
import type { ProjectionLimitRecoveryCandidate } from "./ProjectionStore.ts";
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

/** Whether `next` sends the thread's requests elsewhere; a repeated pick only has a new stamp. */
export const accountChoiceMoves = (
  thread: Pick<OrchestrationV2AppThread, "accountChoice" | "modelSelection">,
  next: ThreadAccountChoice | null,
  now: DateTime.Utc,
) => {
  const key = (stored: ThreadAccountChoice | null | undefined) => {
    const choice = threadAccountChoiceFor(stored, thread.modelSelection.instanceId);
    return (
      choice &&
      JSON.stringify([
        choice.sourceId,
        choice.account,
        threadAccountChoiceStalls(choice, DateTime.toEpochMillis(now)),
      ])
    );
  };
  return key(thread.accountChoice) !== key(next);
};

/** Whether limit recovery set the thread's snooze, rather than the user. */
export const limitRecoveryOwnsSnooze = ({
  limitRecovery,
  snoozedUntil,
}: Pick<OrchestrationV2AppThread, "limitRecovery" | "snoozedUntil">) =>
  limitRecovery?.snooze === true &&
  snoozedUntil != null &&
  DateTime.toEpochMillis(snoozedUntil) ===
    Date.parse(limitRecovery.nextCheckAt ?? limitRecovery.resetAt);

/**
 * Makes a router pause's armed wait due now, because its reset belongs to the account the thread
 * left. The router judges the retry, so a full new account only sets a new wait. Any other hold and a
 * wait that is already due stay as they are, and a snooze the user set still runs out first.
 */
export const recheckRouterPause = (
  paused: ProjectionLimitRecoveryCandidate | undefined,
  requestId: CommandId,
  now: DateTime.Utc,
): Pick<
  OrchestrationV2AppThread,
  "limitRecovery" | "snoozedUntil" | "snoozedAt" | "lastSnoozeWakeAt"
> => {
  const recovery = paused?.limitRecovery;
  if (
    paused?.routerQuotaPause !== true ||
    paused.codex === true ||
    !recovery?.autoResume ||
    recovery.runId !== paused.latestRunId
  )
    return {};
  if (Date.parse(recovery.nextCheckAt ?? recovery.resetAt) <= DateTime.toEpochMillis(now))
    return {};
  return {
    limitRecovery: { ...recovery, nextCheckAt: DateTime.formatIso(now), requestId },
    ...(limitRecoveryOwnsSnooze(paused)
      ? { snoozedUntil: null, snoozedAt: null, lastSnoozeWakeAt: now }
      : {}),
  };
};
