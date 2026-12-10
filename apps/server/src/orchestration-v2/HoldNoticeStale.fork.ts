import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { QUOTA_PIN_HOLD_GRACE_MS } from "../provider/ClaudeKeepWarm.fork.ts";
import { claudeWaitKind, parseClaudeHoldNotice } from "./HoldNotice.fork.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

const ACTIVE_RUN_STATUSES = new Set(["preparing", "starting", "running", "waiting"]);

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
  const { runs, turnItems } = yield* projections.getThreadRecords(
    notice.childThreadId,
    ["runs", "turnItems"],
    {
      runIds: [notice.runId],
      turnItemRunIds: [notice.runId],
      turnItemTypes: ["system_notice"],
    },
  );
  const run = runs[0];
  if (run === undefined || !ACTIVE_RUN_STATUSES.has(run.status)) return true;
  const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
  return !turnItems.some(
    (item) =>
      item.type === "system_notice" &&
      item.keepWarm !== undefined &&
      item.keepWarm.released !== true &&
      claudeWaitKind(item.keepWarm) === notice.kind &&
      (notice.kind === "stalled" || item.keepWarm.account === notice.account) &&
      (item.status === "running" ||
        nowMs - DateTime.toEpochMillis(item.updatedAt) < QUOTA_PIN_HOLD_GRACE_MS),
  );
});
