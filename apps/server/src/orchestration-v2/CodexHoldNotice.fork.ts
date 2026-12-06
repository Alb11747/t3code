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
 * A hold notice's identity is only the hold state the owner sees, not item ids, wait starts or a
 * moving unknown reset. Limitation: a hold that ends and recurs in one run with identical details
 * sends no second notice; the owner's last notice still describes it.
 */
export const delegatedUsageHoldDetails = (hold: ClaudeKeepWarmHold) =>
  [
    hold.account ?? "",
    hold.resetUnknown === true ? "unknown" : hold.resetAt,
    hold.window ?? "",
    hold.kind ?? "",
    hold.reason ?? "",
    hold.protectedReserve === true ? "reserve" : "",
    hold.paced === true ? "paced" : "",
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

export const isDelegatedUsageHoldNotice = (
  messageId: string,
  taskId: string,
  runId: RunId,
  hold: ClaudeKeepWarmHold,
) =>
  parseDelegatedUsageHoldNotice(messageId, delegatedUsageHoldPrefix(taskId, runId))?.details ===
  delegatedUsageHoldDetails(hold);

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
