import type {
  OrchestrationV2ThreadProjection,
  OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import { pendingGuestMessageCount } from "@t3tools/contracts/guestShare";
import type {
  IdleCompactionMode,
  IdleCompactionTier,
  IdleCompactionTierName,
} from "@t3tools/contracts/settings";
import type { ProviderThreadId } from "@t3tools/contracts/baseSchemas";
import {
  derivePendingBackgroundWork,
  backgroundWorkHoldsCompletion,
  isPullRequestWatchTask,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { runOutcome } from "./RestartBackgroundNote.ts";
import { isActiveRun } from "./CommandPolicy.ts";

// Start this long before the cache expires: enough for the session to resume
// and send the compaction while the cache is still warm.
const LEAD_MS = 2 * 60_000;
// Leave room for the compaction request to reach the API while the cache is warm.
export const IDLE_COMPACTION_SEND_MARGIN_MS = 10_000;

export const idleCompactionRefusal = {
  routerUnavailable: "A warm-only router could not be verified.",
  expiryUnknown: "The prompt cache expiry was unknown.",
  expired: "The prompt cache had already expired.",
  nearExpiry: "The prompt cache was too close to expiring.",
  backgroundWork: "Claude still had background or scheduled work.",
} as const;

export const idleCompactionWarning = (reason: string) =>
  reason ? `Automatic compaction was skipped. ${reason}` : "Automatic compaction was skipped.";

export type IdleCompactionRecords = Pick<
  OrchestrationV2ThreadProjection,
  | "thread"
  | "runs"
  | "messages"
  | "providerThreads"
  | "providerTurns"
  | "runtimeRequests"
  | "turnItems"
  | "contextTransfers"
>;

export const idleCompactionUsageFilter = (providerThreadId: ProviderThreadId | null) => ({
  providerTurnThreadIds: providerThreadId === null ? [] : [providerThreadId],
  latestProviderTurnUsageOnly: true as const,
  excludeUnchangedCacheUsage: true as const,
});

/**
 * A one-shot mark covers the idle spell after the run it was set in. Any run that starts
 * after it (a reply, a queued message, the compaction itself) makes it stale.
 */
export function compactOnceApplies(
  requestedAt: string | null | undefined,
  runs: ReadonlyArray<{ readonly startedAt: DateTime.Utc | null }>,
): boolean {
  if (requestedAt == null) return false;
  const requestedMs = Date.parse(requestedAt);
  return !runs.some(
    (run) => run.startedAt !== null && DateTime.toEpochMillis(run.startedAt) > requestedMs,
  );
}

/**
 * How an idle thread qualifies to compact before its cache expires: "tiers" by its reuse tier, or
 * "forced" by its own setting. An applicable one-shot mark counts as "always" in any mode but off.
 */
export function idleCompactionScope(
  mode: IdleCompactionMode,
  threadOverride: boolean | null | undefined,
  compactOnce = false,
): "forced" | "tiers" | null {
  if (mode === "off" || threadOverride === false) return null;
  if (threadOverride === true || compactOnce) return "forced";
  return mode === "beforeCacheExpires" ? "tiers" : null;
}

const idleCompactionTierCompacts = (tier: IdleCompactionTier, usedTokens: number) =>
  tier.enabled && usedTokens >= tier.minTokens;

/**
 * Whether the window's thread compacts. A forced thread uses the waiting minimum, since its own
 * setting says it will be back. `isWaiting` runs only when sync signals leave the tier open and it
 * changes the outcome, because it reads more history.
 */
export function idleCompactionCompacts<E, R>(
  scope: "forced" | "tiers",
  tiers: Record<IdleCompactionTierName, IdleCompactionTier>,
  window: {
    readonly usedTokens: number;
    readonly settled: boolean;
    readonly hasWakeSignal: boolean;
  },
  isWaiting: Effect.Effect<boolean, E, R>,
): Effect.Effect<boolean, E, R> {
  const waiting = idleCompactionTierCompacts(tiers.waiting, window.usedTokens);
  if (scope === "forced") return Effect.succeed(window.usedTokens >= tiers.waiting.minTokens);
  if (window.hasWakeSignal) return Effect.succeed(waiting);
  const rest = idleCompactionTierCompacts(
    window.settled ? tiers.settled : tiers.open,
    window.usedTokens,
  );
  if (waiting === rest) return Effect.succeed(rest);
  return Effect.map(isWaiting, (isWaitingThread) => (isWaitingThread ? waiting : rest));
}

export interface IdleCompactionPolicy {
  readonly compactSnoozed: boolean;
  /** When scheduled tasks will next send to this thread. */
  readonly scheduledWakesMs: ReadonlyArray<number>;
}

// Fork: agents list unfinished work in an entry that starts a line with "NOT DONE", sometimes
// tagged "(changed)" or "(unchanged)". An entry that is only "none" or "nothing" has none left.
const NOT_DONE = /^[ \t*#-]*NOT DONE\b(?!\W*(?:(?:un)?changed\W+)?[Nn]o(?:ne|thing)\b[^\w\n]*$)/m;

const DEFAULT_POLICY: IdleCompactionPolicy = {
  compactSnoozed: false,
  scheduledWakesMs: [],
};

export function isPendingMessageUserInput(request: OrchestrationV2RuntimeRequest): boolean {
  return (
    request.status === "pending" &&
    request.kind === "user_input" &&
    request.responseCapability.type === "message"
  );
}

export function hasBlockingIdleCompactionWork({
  runs,
  runtimeRequests,
  contextTransfers,
  thread,
}: Pick<
  IdleCompactionRecords,
  "runs" | "runtimeRequests" | "contextTransfers" | "thread"
>): boolean {
  return (
    // A secret card is only answerable while its run is live, including checkpoint wait.
    runs.some((run) => run.status === "queued" || isActiveRun(run)) ||
    runtimeRequests.some(
      (request) => request.status === "pending" && !isPendingMessageUserInput(request),
    ) ||
    // A pending merge-back belongs to the user's next message.
    contextTransfers.some(
      (transfer) =>
        transfer.type === "merge_back" &&
        transfer.targetThreadId === thread.id &&
        transfer.status === "pending",
    )
  );
}

/**
 * When an idle Claude thread should compact, or null when it should not. The
 * window ends when the prompt cache of Claude's last request expires (1h on
 * subscriptions, 5m on API keys); compacting after that pays a full uncached
 * read.
 */
export function idleCompactionWindow(
  records: IdleCompactionRecords,
  nowMs: number,
  policy: IdleCompactionPolicy = DEFAULT_POLICY,
) {
  const { thread, runs, messages, providerThreads, providerTurns } = records;
  if (thread.deletedAt !== null || thread.archivedAt !== null) return null;
  const snoozeEndMs =
    thread.snoozedUntil == null ? null : DateTime.toEpochMillis(thread.snoozedUntil);
  const snoozed = snoozeEndMs !== null && snoozeEndMs > nowMs;
  // Fork: delegated tasks are subagents with their own Claude session and are resumed later, so
  // they compact like listed threads, also while waiting on their own background work (result
  // picks pass over T3's compaction runs). A native subagent has no session of its own and is
  // skipped by the session check below.
  if (thread.lineage.sideChat === true || thread.lineage.workflowStep === true) return null;
  // A removed or steered queued message leaves a cancelled run that never started.
  const latestRun = runs
    .filter((run) => run.status !== "cancelled" || run.startedAt !== null)
    .reduce<(typeof runs)[number] | null>(
      (latest, run) => (latest === null || run.ordinal > latest.ordinal ? run : latest),
      null,
    );
  // Fork: a stopped turn leaves its prompt cache as warm as a finished one. A completed run that
  // lost awaited background work waits for its restart-continuation note.
  if (
    latestRun === null ||
    (latestRun.status !== "interrupted" && runOutcome(latestRun) !== "completed") ||
    latestRun.completedAt === null
  )
    return null;
  const message = messages.find((candidate) => candidate.id === latestRun.userMessageId);
  // Never compact a compaction, so one idle spell compacts at most once.
  if (message === undefined || message.text.trim().toLowerCase() === "/compact") return null;
  if (hasBlockingIdleCompactionWork(records)) return null;
  const providerThread = providerThreads.find(
    (candidate) => candidate.id === thread.activeProviderThreadId,
  );
  // The thread's current selection receives the /compact, so it must still be this Claude session.
  if (
    providerThread?.driver !== "claudeAgent" ||
    providerThread.id !== latestRun.providerThreadId ||
    providerThread.providerInstanceId !== thread.providerInstanceId ||
    latestRun.providerInstanceId !== thread.providerInstanceId ||
    // The prompt cache is per model, so compacting on a newly selected model reads cold.
    latestRun.modelSelection.model !== thread.modelSelection.model
  )
    return null;
  const usages = providerTurns
    .filter((turn) => turn.providerThreadId === providerThread.id && turn.tokenUsage !== undefined)
    .map((turn) => turn.tokenUsage!)
    .toSorted((left, right) => Date.parse(right.updatedAt) - Date.parse(left.updatedAt));
  const usedTokens = usages[0]?.usedTokens ?? 0;
  // A full cache hit inherits the previous TTL for that session when known.
  // Without an expiry, there is no deadline to use for arming the timer.
  const expiresAt = usages[0]?.promptCacheExpiresAt;
  const endMs = expiresAt === undefined ? Number.NaN : Date.parse(expiresAt);
  if (!Number.isFinite(endMs) || nowMs >= endMs) return null;
  // Fork: a snooze's end starts no turn, so a thread unsnoozed before its cache expires is an
  // ordinary idle thread by then. With snoozed threads off, it must end before compaction starts.
  const snoozeHoldsMs = snoozed && !policy.compactSnoozed ? snoozeEndMs : null;
  if (snoozeHoldsMs !== null && snoozeHoldsMs >= endMs - LEAD_MS) return null;
  const wakesMs = policy.scheduledWakesMs;
  // A wake before the cache expires reuses it, and its own run schedules the next check.
  if (wakesMs.some((wakeMs) => wakeMs < endMs)) return null;
  const delegated = thread.lineage.relationshipToParent === "subagent";
  const lastAnswer = messages.findLast(
    (candidate) => candidate.role === "assistant" && candidate.runId === latestRun.id,
  );
  return {
    runId: latestRun.id,
    startMs: endMs - LEAD_MS,
    endMs,
    usedTokens,
    // Fork: subagents never settle, so a delegated task its parent never resumed counts as settled,
    // also with work left: few of those come back. A settled thread with work left counts as open.
    settled:
      (delegated && latestRun.ordinal === 1) ||
      ((thread.settledAt !== null || thread.settledOverride === "settled") &&
        !NOT_DONE.test(lastAnswer?.text ?? "")),
    hasWakeSignal: idleWaitSignal(records, latestRun, nowMs, wakesMs),
  };
}

/**
 * The synchronous half of the waiting tier: something is due to bring the user or agent back to
 * this idle thread. Independent of provider, compaction settings and token counts, so provider
 * retention can share it (`ProjectionStore.hasIdleCompactionWait` is the async half).
 */
export function idleWaitSignal(
  records: Pick<
    IdleCompactionRecords,
    "thread" | "runs" | "providerThreads" | "runtimeRequests" | "turnItems"
  >,
  latestRun: IdleCompactionRecords["runs"][number],
  nowMs: number,
  scheduledWakesMs: ReadonlyArray<number>,
): boolean {
  const { thread, runs, providerThreads, runtimeRequests, turnItems } = records;
  const backgroundWork = derivePendingBackgroundWork({
    latestRun,
    runs,
    providerThreads,
    turnItems,
    activeProviderThreadId: thread.activeProviderThreadId,
    pullRequests: thread.pullRequests,
    issueWatches: thread.issueWatches,
  });
  return (
    scheduledWakesMs.length > 0 ||
    // The user means to come back to a snoozed thread.
    (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs) ||
    pendingGuestMessageCount(thread.guestShare) > 0 ||
    thread.needsAttention != null ||
    runtimeRequests.some(isPendingMessageUserInput) ||
    backgroundWorkHoldsCompletion(backgroundWork) ||
    backgroundWork.some(isPullRequestWatchTask)
  );
}

export const lastStartedOrPendingRun = (runs: IdleCompactionRecords["runs"]) =>
  runs.reduce<(typeof runs)[number] | undefined>(
    (latest, run) =>
      (run.status !== "cancelled" || run.startedAt !== null) &&
      (latest === undefined || run.ordinal > latest.ordinal)
        ? run
        : latest,
    undefined,
  );
