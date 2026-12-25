import {
  isCompactionCommandMessage,
  isProviderNativeSubagentThread,
  latestProviderTurnForAttempt,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { isIdleCompactionMessageId } from "@t3tools/contracts/idleCompactionRun.fork";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";

import { hasBlockingIdleCompactionWork } from "./IdleCompaction.ts";

/** Room for a slow checkpoint, which a finished run's reaction waits for. */
export const TURN_END_WINDOW = Duration.minutes(10);

type TurnEndProjection = Pick<
  OrchestrationV2ThreadProjection,
  "thread" | "runs" | "messages" | "runtimeRequests" | "contextTransfers"
>;

/** Whether T3 may compact between `ended`, the thread's latest run, and the queued `next`. */
export function canCompactAtTurnEnd(
  projection: TurnEndProjection,
  ended: OrchestrationV2Run,
  next?: OrchestrationV2Run,
): boolean {
  const { thread, messages } = projection;
  const isCompaction = (run: OrchestrationV2Run) =>
    isIdleCompactionMessageId(run.userMessageId) ||
    messages.some(
      (message) => message.id === run.userMessageId && isCompactionCommandMessage(message),
    );
  return (
    ended.status === "completed" &&
    !isCompaction(ended) &&
    thread.archivedAt === null &&
    thread.deletedAt === null &&
    (thread.handoff === undefined || thread.handoff.state === "failed") &&
    thread.settledOverride !== "settled" &&
    // As before a cache expires: these are answered once, or have no session of their own.
    thread.lineage.sideChat !== true &&
    thread.lineage.workflowStep !== true &&
    !isProviderNativeSubagentThread(thread) &&
    // The `/compact` goes to the thread's current conversation, which must be the one that ended.
    ended.providerInstanceId === thread.providerInstanceId &&
    ended.providerThreadId === thread.activeProviderThreadId &&
    !hasBlockingIdleCompactionWork({ ...projection, runs: [] }) &&
    (next === undefined ||
      (next.providerInstanceId === ended.providerInstanceId &&
        next.freshContext !== true &&
        next.afterCompactionMessageId === undefined &&
        !isCompaction(next)))
  );
}

/**
 * The context size a run last reported. Unknown when a compaction finished after that report,
 * which would otherwise make T3 compact a conversation the provider has just compacted.
 */
export function contextTokensAtRunEnd(
  run: OrchestrationV2Run,
  providerTurns: OrchestrationV2ThreadProjection["providerTurns"],
  compactions: ReadonlyArray<OrchestrationV2TurnItem>,
): number | undefined {
  const usage = latestProviderTurnForAttempt(providerTurns, run.activeAttemptId)?.tokenUsage;
  if (usage === undefined) return undefined;
  const reportedMs = Date.parse(usage.updatedAt);
  return compactions.some(
    (item) => item.completedAt !== null && DateTime.toEpochMillis(item.completedAt) > reportedMs,
  )
    ? undefined
    : usage.usedTokens;
}
