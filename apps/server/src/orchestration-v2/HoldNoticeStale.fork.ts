import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { QUOTA_PIN_HOLD_GRACE_MS } from "../provider/ClaudeKeepWarm.fork.ts";
import type { RunId, ThreadId } from "@t3tools/contracts";

import { parseClaudeHoldNotice, sameClaudeWait } from "./HoldNotice.fork.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

const ACTIVE_RUN_STATUSES = new Set(["preparing", "starting", "running", "waiting"]);

/**
 * A run's router wait items from its current attempt. A provider turn of an earlier attempt can
 * leave a hold item that says nothing about the wait now.
 */
export const currentWaitItems = Effect.fn("HoldNotice.currentWaitItems")(function* (
  projections: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  childThreadId: ThreadId,
  runId: RunId,
) {
  const { thread, runs } = yield* projections.getThreadRecords(childThreadId, ["runs"], {
    runIds: [runId],
  });
  const run = runs[0];
  if (run === undefined) return { thread, run, items: [] };
  const { turnItems, providerTurns } = yield* projections.getThreadRecords(
    childThreadId,
    ["turnItems", "providerTurns"],
    {
      turnItemRunIds: [runId],
      turnItemTypes: ["system_notice"],
      providerTurnAttemptIds: run.activeAttemptId === null ? [] : [run.activeAttemptId],
    },
  );
  const currentTurns = new Set(providerTurns.map((turn) => turn.id));
  const items = turnItems.flatMap((item) =>
    item.type === "system_notice" &&
    item.keepWarm !== undefined &&
    (item.providerTurnId === null || currentTurns.has(item.providerTurnId))
      ? [{ ...item, keepWarm: item.keepWarm }]
      : [],
  );
  return { thread, run, items };
});

/**
 * Whether a Claude wait notice describes a wait that is over. Undefined for any other message.
 * A hold item that ended within the poll grace still counts: the next poll often sees the same
 * wait again after a router re-place or retry.
 */
export const claudeHoldNoticeIsStale = Effect.fn("HoldNotice.isStale")(function* (
  projections: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  messageId: string,
) {
  const notice = parseClaudeHoldNotice(messageId);
  if (notice === undefined) return undefined;
  const { run, items } = yield* currentWaitItems(projections, notice.childThreadId, notice.runId);
  if (run === undefined || !ACTIVE_RUN_STATUSES.has(run.status)) return true;
  const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
  return !items.some(
    (item) =>
      item.keepWarm.released !== true &&
      sameClaudeWait(notice, item.keepWarm) &&
      (item.status === "running" ||
        nowMs - DateTime.toEpochMillis(item.updatedAt) < QUOTA_PIN_HOLD_GRACE_MS),
  );
});
