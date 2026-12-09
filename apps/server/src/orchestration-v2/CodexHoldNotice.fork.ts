import {
  type ClaudeKeepWarmHold,
  CommandId,
  type CodexUsageHold,
  type MessageId,
  type OrchestrationV2Run,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import type { OrchestratorV2Shape } from "./Orchestrator.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

export const CODEX_HOLD_KEY = "codex:";
export const DELEGATED_HOLD_PREFIX = "message:delegated-task-held:";
export const DELEGATED_CODEX_HOLD_PREFIX = DELEGATED_HOLD_PREFIX + CODEX_HOLD_KEY;
export const DELEGATED_USAGE_HOLD_PREFIX = DELEGATED_HOLD_PREFIX + "usage:";
export const CODEX_HOLD_STATUSES = ["starting", "running"] as const;

export function activeCodexHold(run: OrchestrationV2Run | undefined) {
  // The submission can record running before it clears the admission token.
  return run?.status === "starting" || run?.status === "running"
    ? (run.codexUsageHold ?? undefined)
    : undefined;
}

export const codexHoldKey = (runId: RunId, hold?: CodexUsageHold) =>
  `${CODEX_HOLD_KEY}${encodeURIComponent(runId)}:${hold === undefined ? "" : encodeURIComponent(hold.token)}`;

/**
 * A hold notice's ID records the hold the owner was told, without the release time or a moving
 * unknown reset. Limitation: a hold that ends and recurs in one run with the same account, kind
 * and reset sends no second notice; the owner's last notice still describes it.
 */
export const delegatedUsageHoldDetails = (hold: ClaudeKeepWarmHold) =>
  [
    hold.account ?? "",
    hold.resetUnknown === true ? "unknown" : hold.resetAt,
    hold.window ?? "",
    hold.kind ?? "",
    hold.reason ?? "",
    hold.protectedReserve === true ? "reserve" : "",
    // Was the router pacing flag; the empty slot keeps earlier notice IDs matching.
    "",
    hold.waitingForAccount === true ? "waiting" : "",
    hold.usageHoldOverride === true ? "override" : "",
  ]
    .map(encodeURIComponent)
    .join(":");

/** Notices for one task's run are `<prefix><attempt>:<details>`, numbered in sending order. */
export const delegatedUsageHoldPrefix = (taskId: string, runId: RunId) =>
  `${DELEGATED_USAGE_HOLD_PREFIX}${encodeURIComponent(taskId)}:${encodeURIComponent(runId)}:`;

export const delegatedUsageHoldMessageId = (
  taskId: string,
  runId: RunId,
  attempt: number,
  hold: ClaudeKeepWarmHold,
) => `${delegatedUsageHoldPrefix(taskId, runId)}${attempt}:${delegatedUsageHoldDetails(hold)}`;

export function parseDelegatedUsageHoldNotice(messageId: string, prefix: string) {
  if (!messageId.startsWith(prefix)) return undefined;
  const rest = messageId.slice(prefix.length);
  const separator = rest.indexOf(":");
  const attempt = Number(rest.slice(0, separator));
  return separator > 0 && Number.isSafeInteger(attempt)
    ? { attempt, details: rest.slice(separator + 1) }
    : undefined;
}

// The router re-derives a reset on each recheck, so the same reset can differ by sub-second
// jitter and straddle a minute boundary. A reset that moves less than this is the same hold.
const SAME_RESET_TOLERANCE_MS = 60_000;

// Fields of `delegatedUsageHoldDetails` that make a new hold for the owner. The router re-checks
// every few minutes and can flip reason, reserve, pacing, waiting, override or window flags while
// the hold is unchanged for the owner, and each extra notice re-reads the owner's whole context.
const ACCOUNT = 0;
const RESET = 1;
const KIND = 3;

/**
 * Whether a sent notice's details describe `hold`: the same account and kind, and the same reset
 * or one that moved by under a minute. Comparing with the last notice sent keeps a slow drift from
 * hiding a reset that moved by minutes.
 */
export function sameDelegatedUsageHold(details: string, hold: ClaudeKeepWarmHold) {
  const sent = details.split(":");
  const current = delegatedUsageHoldDetails(hold).split(":");
  if (sent.length !== current.length) return false;
  if (sent[ACCOUNT] !== current[ACCOUNT] || sent[KIND] !== current[KIND]) return false;
  if (sent[RESET] === current[RESET]) return true;
  const previous = Date.parse(decodeURIComponent(sent[RESET] ?? ""));
  const next = Date.parse(decodeURIComponent(current[RESET] ?? ""));
  return (
    Number.isFinite(previous) &&
    Number.isFinite(next) &&
    Math.abs(previous - next) < SAME_RESET_TOLERANCE_MS
  );
}

export const isDelegatedUsageHoldNotice = (
  messageId: string,
  taskId: string,
  runId: RunId,
  hold: ClaudeKeepWarmHold,
) => {
  const notice = parseDelegatedUsageHoldNotice(messageId, delegatedUsageHoldPrefix(taskId, runId));
  return notice !== undefined && sameDelegatedUsageHold(notice.details, hold);
};

export function describeCodexHold(hold: CodexUsageHold) {
  if (hold.reason === "paused") return "Codex is paused and will continue when it is unpaused.";
  return hold.resetAt === null
    ? "Codex is waiting for subscription quota. It will retry when quota is available."
    : `Codex is waiting for subscription quota to reset at ${hold.resetAt}.`;
}

export const activeCodexHoldNotice = Effect.fnUntraced(function* (
  projections: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  threadId: ThreadId,
  key: string,
) {
  const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], {
    runStatuses: CODEX_HOLD_STATUSES,
  });
  return runs.some((run) => {
    const hold = activeCodexHold(run);
    return hold !== undefined && codexHoldKey(run.id, hold) === key;
  });
});

export const cancelQueuedCodexHoldNotices = Effect.fn("CodexHoldNotice.cancelQueued")(function* (
  projections: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  engine: Pick<OrchestratorV2Shape, "dispatch">,
  ownerThreadId: ThreadId,
  prefix: string,
  active: ReadonlyArray<MessageId>,
) {
  const { runs } = yield* projections.getThreadRecords(ownerThreadId, ["runs"], {
    runStatuses: ["queued"],
  });
  for (const run of runs) {
    if (active.includes(run.userMessageId) || !run.userMessageId.startsWith(prefix)) continue;
    yield* engine.dispatch({
      type: "queued-run.cancel",
      commandId: CommandId.make(`server:codex-hold-cancel:${run.id}`),
      threadId: ownerThreadId,
      runId: run.id,
    });
  }
});
