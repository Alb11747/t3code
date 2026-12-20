import type { OrchestrationV2Run, PendingDeliveryPage, ThreadId } from "@t3tools/contracts";
import { isExpiredFyi } from "../../../orchestration-v2/FyiInbox.fork.ts";
import * as DateTime from "effect/DateTime";

// Use immutable run order across both lanes. Queue positions only order one lane
// and can change when a steer arrives. Never read inbox bodies to build this view.
export function pendingDeliveryPage(
  threadId: ThreadId,
  runs: ReadonlyArray<OrchestrationV2Run>,
  now: DateTime.Utc,
  cursor = 0,
  limit = 20,
): typeof PendingDeliveryPage.Type {
  const queued = runs
    .filter((run) => run.status === "queued" && run.ordinal >= cursor)
    .sort((a, b) => a.ordinal - b.ordinal);

  return {
    threadId,
    // Advance over expired rows even when the entire page expired before timer cleanup.
    pending: queued
      .slice(0, limit)
      .filter((run) => !isExpiredFyi(run, now))
      .map((run) => {
        const afterCompaction = run.afterCompactionMessageId ?? run.steerAfterCompactionMessageId;
        return {
          runId: run.id,
          messageId: run.userMessageId,
          requestedAt: DateTime.formatIso(run.requestedAt),
          ageMs: Math.max(0, DateTime.toEpochMillis(now) - DateTime.toEpochMillis(run.requestedAt)),
          lane: run.inboxOnly ? "inbox" : "queue",
          state: run.deliveryUncertain
            ? "uncertain"
            : run.queueHeld
              ? "held"
              : run.inboxOnly
                ? "passive"
                : "queued",
          ...(afterCompaction === undefined ? {} : { afterCompaction }),
          ...(run.inboxExpiresAt === undefined
            ? {}
            : { expiresAt: DateTime.formatIso(run.inboxExpiresAt) }),
          ...(run.inboxFlushAt === undefined
            ? {}
            : { flushAt: DateTime.formatIso(run.inboxFlushAt) }),
        };
      }),
    nextCursor: queued[limit]?.ordinal ?? null,
  };
}
