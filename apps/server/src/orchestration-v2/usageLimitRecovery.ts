import { CommandId, MessageId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import { CODEX_USAGE_RECHECK_MS } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import type * as ProjectionStore from "./ProjectionStore.ts";

// Fork: Codex quota waits (native limit, unknown reset) arm here too; upstream's Orchestrator
// auto-settle check imports this module, so the fork body must live here, not in the worker.
export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;

export function limitRecoveryCommand(
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
  ready = false,
): OrchestrationV2Command | null {
  if (
    thread.status !== "failed" ||
    thread.lastErrorClass !== "usage_limit" ||
    (thread.codex === true && thread.codexQuotaWait === "return-error") ||
    !thread.latestRunId ||
    (thread.usageLimitResetAt == null &&
      !(
        thread.codex === true &&
        (thread.codexQuotaWait === "until-reset" ||
          (thread.codexQuotaWait === undefined &&
            thread.codexFunding === undefined &&
            thread.planUsageOnly))
      )) ||
    thread.archivedAt !== null ||
    thread.settledOverride === "settled" ||
    thread.pendingRuntimeRequest !== null
  )
    return null;
  const resetAt = thread.usageLimitResetAt ?? null;
  const resetMs = resetAt === null ? Infinity : Date.parse(resetAt);
  // An already-expired window reported with a fresh failure cannot start a retry loop.
  if (
    (resetAt !== null && !Number.isFinite(resetMs)) ||
    resetMs <=
      DateTime.toEpochMillis(
        thread.latestRunCompletedAt ?? thread.latestRunRequestedAt ?? thread.updatedAt,
      )
  )
    return null;
  const identity = `${thread.id}:${thread.latestRunId}:${resetMs}`;
  const recovery = thread.limitRecovery;
  if (
    recovery?.runId !== thread.latestRunId ||
    (recovery.resetUnknown ? null : recovery.resetAt) !== resetAt
  ) {
    if (nowMs - resetMs > MAX_OVERDUE_ARM_MS) return null;
    // "Pause until reset" promises a resume, whatever the global setting.
    // A per-thread resume of the run a refused continuation retries still applies.
    const resumes =
      autoResume ||
      thread.pausedUntilReset === true ||
      thread.routerQuotaPause === true ||
      (recovery?.autoResume === true && recovery.runId === thread.refusedContinuationOfRunId);
    if (!resumes && (resetAt === null || !snooze || resetMs <= nowMs)) return null;
    return {
      type: "thread.metadata.update",
      commandId: CommandId.make(`limit-arm:${identity}`),
      threadId: thread.id,
      limitRecovery: {
        runId: thread.latestRunId,
        // Keep the old ISO field decodable. This timestamp is a check, not a reported reset.
        resetAt: resetAt ?? DateTime.formatIso(DateTime.makeUnsafe(nowMs + CODEX_USAGE_RECHECK_MS)),
        ...(resetAt === null ? { resetUnknown: true as const } : {}),
        autoResume: resumes,
        snooze: snooze && resetAt !== null && resetMs > nowMs,
      },
    };
  }
  const nextCheckMs = Date.parse(recovery.nextCheckAt ?? recovery.resetAt);
  const snoozedUntil =
    thread.snoozedUntil == null ? null : DateTime.toEpochMillis(thread.snoozedUntil);
  if (
    !recovery.autoResume ||
    (!ready && nextCheckMs > nowMs) ||
    (snoozedUntil !== null &&
      snoozedUntil > nowMs &&
      !(ready && recovery.snooze && snoozedUntil === nextCheckMs))
  )
    return null;
  const deliveryIdentity = `${identity}:${recovery.requestId ?? "legacy"}`;
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`limit-resume:${deliveryIdentity}`),
    messageId: MessageId.make(`limit-resume:${deliveryIdentity}`),
    threadId: thread.id,
    usageLimitContinuationOfRunId: thread.latestRunId,
    ...(ready ? { usageLimitReady: true } : {}),
    ...(recovery.requestId === undefined
      ? {}
      : { usageLimitRecoveryRequestId: recovery.requestId }),
    text: "Continue where you left off.",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}
