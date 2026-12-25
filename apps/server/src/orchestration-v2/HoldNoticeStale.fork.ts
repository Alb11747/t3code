import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";

import { QUOTA_PIN_HOLD_GRACE_MS } from "../provider/ClaudeKeepWarm.fork.ts";
import type { OrchestrationV2AppThread } from "@t3tools/contracts/orchestrationV2";
import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";

import {
  claudeRunHoldNoticePrefix,
  parseClaudeHoldNotice,
  sameClaudeWait,
} from "./HoldNotice.fork.ts";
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
 * The wait shown on a provider-native subagent, read from its row in the parent. The subagent has
 * no run, so its notices name the parent's run that started it.
 */
const nativeSubagentWait = Effect.fn("HoldNotice.nativeSubagentWait")(function* (
  projections: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  child: Pick<OrchestrationV2AppThread, "id" | "lineage">,
  runId: RunId,
) {
  const { parentThreadId, relationshipToParent } = child.lineage;
  if (parentThreadId === null || relationshipToParent !== "subagent") return undefined;
  const { turnItems } = yield* projections.getThreadRecords(parentThreadId, ["turnItems"], {
    turnItemRunIds: [runId],
    turnItemTypes: ["subagent"],
  });
  for (const item of turnItems) {
    if (item.type === "subagent" && item.childThreadId === child.id && item.status === "running")
      return item.routerHold;
  }
  return undefined;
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
  const { thread, run, items } = yield* currentWaitItems(
    projections,
    notice.childThreadId,
    notice.runId,
  );
  if (run === undefined) {
    const hold = yield* nativeSubagentWait(projections, thread, notice.runId);
    return hold == null || !sameClaudeWait(notice, hold);
  }
  if (!ACTIVE_RUN_STATUSES.has(run.status)) return true;
  const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
  return !items.some(
    (item) =>
      item.keepWarm.released !== true &&
      sameClaudeWait(notice, item.keepWarm) &&
      (item.status === "running" ||
        nowMs - DateTime.toEpochMillis(item.updatedAt) < QUOTA_PIN_HOLD_GRACE_MS),
  );
});

/** A range read on the message-id key; no owner filter, so the plan stays on that key. */
export const sentClaudeWaitNoticesQuery = (
  sql: SqlClient.SqlClient,
  childThreadId: ThreadId,
  runId: RunId,
  explain = false,
) => {
  const prefix = claudeRunHoldNoticePrefix(childThreadId, runId);
  return sql<Record<string, unknown>>`
    ${explain ? sql.literal("EXPLAIN QUERY PLAN") : sql``}
    SELECT message_id, run_id, thread_id FROM orchestration_v2_projection_messages
    WHERE message_id >= ${prefix} AND message_id < ${prefix + "\uffff"}
  `;
};

/** Every owner's wait notices for one run, newest generation first. */
export const sentClaudeWaitNotices = Effect.fn("HoldNotice.sent")(function* (
  childThreadId: ThreadId,
  runId: RunId,
) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sentClaudeWaitNoticesQuery(sql, childThreadId, runId).pipe(
    NodeSqliteClient.readOnly,
  );
  return rows
    .flatMap((row) => {
      const notice = parseClaudeHoldNotice(String(row.message_id));
      return notice === undefined
        ? []
        : [
            {
              ...notice,
              ownerThreadId: row.thread_id as ThreadId,
              ownerRunId: (row.run_id ?? null) as RunId | null,
            },
          ];
    })
    .toSorted((left, right) => right.generation - left.generation);
});
