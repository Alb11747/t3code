import * as Schema from "effect/Schema";
import { IsoDateTime, MessageId, NonNegativeInt, RunId, ThreadId } from "./baseSchemas.ts";

// Inbox IDs are metadata only. Reading this page never claims or acknowledges a message.
export const PendingDeliveryPage = Schema.Struct({
  threadId: ThreadId,
  pending: Schema.Array(
    Schema.Struct({
      runId: RunId,
      messageId: MessageId,
      requestedAt: IsoDateTime,
      ageMs: NonNegativeInt,
      lane: Schema.Literals(["queue", "inbox"]),
      state: Schema.Literals(["uncertain", "held", "passive", "queued"]),
      afterCompaction: Schema.optional(MessageId),
      expiresAt: Schema.optional(IsoDateTime),
      flushAt: Schema.optional(IsoDateTime),
    }),
  ),
  nextCursor: Schema.NullOr(NonNegativeInt),
});
