import {
  TurnItemId,
  type MessageDeliveryReceipt,
  type MessageId,
  type OrchestrationV2Run,
  type PendingDeliveryPage,
  type ThreadId,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import type { ThreadManagementServiceShape } from "../../../orchestration-v2/ThreadManagementService.ts";
import { DELEGATED_COMPLETION_HOLD_PREFIX } from "../../../orchestration-v2/ReportToDeliveryFailure.fork.ts";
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
          ...(run.waitsForBackgroundWork === undefined
            ? {}
            : { waitsForBackgroundWork: run.waitsForBackgroundWork.work }),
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

// A queued run can be cancelled when its message moves to a receiving run.
// Follow the current message and require the item to corroborate that binding.
export const messageDeliveryReceipt = Effect.fn("messageDeliveryReceipt")(function* (
  threads: Pick<ThreadManagementServiceShape, "getTurnItem">,
  projection: Pick<OrchestrationV2ThreadProjection, "thread" | "messages" | "runs">,
  messageId: MessageId,
) {
  const threadId = projection.thread.id;
  const base = {
    threadId,
    messageId,
    attachment: "unknown",
    providerDelivery: "unknown",
    acknowledgement: "unknown",
  } as const;
  const message = projection.messages.find((m) => m.id === messageId);
  const run = projection.runs.find((r) => r.id === message?.runId);
  // A refused completion has a runless error and may never have entered the queue.
  const { item: hold } = yield* threads.getTurnItem({
    threadId,
    itemId: TurnItemId.make(DELEGATED_COMPLETION_HOLD_PREFIX + messageId),
  });
  const receipt = {
    ...base,
    ...(hold?.type === "error"
      ? { bindingHoldRecordedAt: DateTime.formatIso(hold.updatedAt) }
      : {}),
  };
  if (!run) return receipt;
  if (run.deliveryUncertain || run.boundaryOffer)
    return { ...receipt, attachment: "uncertain" as const };
  if (run.status === "queued") {
    return {
      ...receipt,
      attachment: isExpiredFyi(run, yield* DateTime.now) ? "expired" : "pending",
    } as const;
  }
  // Expiry leaves a cancelled inbox run. Compare against cancellation time so
  // an earlier cancellation cannot turn into expiry just because time passed.
  if (
    run.status === "cancelled" &&
    run.completedAt !== null &&
    isExpiredFyi({ ...run, status: "queued" }, run.completedAt)
  )
    return { ...receipt, attachment: "expired" } as const;
  const { item } = yield* threads.getTurnItem({
    threadId,
    itemId: derive.userTurnItem({ messageId }),
  });
  if (
    !item ||
    item.runId !== run.id ||
    (item.type === "user_message" && item.messageId !== messageId) ||
    (item.type !== "user_message" && item.type !== "notification")
  )
    return receipt;
  // Dispatch itself can mark the item completed. Only a later steer receipt
  // carries the same provider evidence used by ThreadManagementService.sendToThread.
  const confirmed =
    item.type === "user_message" &&
    (item.inputIntent === "steer" || item.inputIntent === "promoted_queued_to_steer") &&
    item.status === "completed" &&
    item.startedAt !== null &&
    item.completedAt !== null &&
    DateTime.isGreaterThan(item.completedAt, item.startedAt);
  return {
    ...receipt,
    attachment: "attached",
    receivingRunId: run.id,
    runStatus: run.status,
    providerDelivery: confirmed ? "confirmed" : "unknown",
  } as const satisfies typeof MessageDeliveryReceipt.Type;
});
