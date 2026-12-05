import type { MessageId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import type {
  ProjectionRecordField,
  ProjectionRecordFilter,
  ProjectionRecords,
} from "./ProjectionStore.ts";

export const COMPACTION_BACKLOG_FAILURE_CODE = "compaction_backlog";

export const readCompactionBacklogError = Effect.fn("readCompactionBacklogError")(function* <E>(
  store: {
    readonly getThreadRecords: <K extends ProjectionRecordField>(
      threadId: ThreadId,
      fields: ReadonlyArray<K>,
      filter?: ProjectionRecordFilter,
    ) => Effect.Effect<ProjectionRecords<K>, E>;
  },
  threadId: ThreadId,
  limit: number,
  compactingMessageId?: MessageId,
) {
  const { runs, turnItems } = yield* store.getThreadRecords(threadId, ["runs", "turnItems"], {
    runStatuses: ["queued"],
    turnItemTypes: ["user_message"],
    turnItemStatuses: ["pending"],
  });
  const queued = runs.filter(
    (run) =>
      compactingMessageId === undefined ||
      (run.userMessageId !== compactingMessageId &&
        run.afterCompactionMessageId !== compactingMessageId),
  );
  const queuedMessageIds = new Set(runs.map((run) => run.userMessageId));
  const unreadSteers = new Set(
    turnItems.flatMap((item) =>
      item.type === "user_message" &&
      (item.inputIntent === "steer" || item.inputIntent === "promoted_queued_to_steer") &&
      !queuedMessageIds.has(item.messageId)
        ? [item.messageId]
        : [],
    ),
  );
  const total = queued.length + unreadSteers.size;
  if (total <= limit) return undefined;

  const { messages } = yield* store.getThreadRecords(threadId, ["messages"], {
    messageIds: queued.map((run) => run.userMessageId),
  });
  const boundary = new Set(
    messages.filter((message) => message.atToolBoundary === true).map((message) => message.id),
  );
  let held = 0;
  let pendingSteers = unreadSteers.size;
  for (const run of queued) {
    if (run.queueHeld === true) held++;
    else if (
      run.boundaryOffer !== undefined ||
      run.deliveryIntent !== undefined ||
      boundary.has(run.userMessageId)
    )
      pendingSteers++;
  }
  return `Compaction refused: ${total} pending or queued messages (${pendingSteers} pending steers, ${total - pendingSteers - held} queued turns, ${held} held messages) exceed maxPendingMessages ${limit}. Handle the waiting messages first or raise maxPendingMessages and try again.`;
});
