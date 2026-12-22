import { OrchestrationV2RunStatus } from "./orchestrationV2.ts";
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
      /** The account change needs a new process, which would end this work. */
      waitsForBackgroundWork: Schema.optional(Schema.Array(Schema.String)),
      expiresAt: Schema.optional(IsoDateTime),
      flushAt: Schema.optional(IsoDateTime),
    }),
  ),
  nextCursor: Schema.NullOr(NonNegativeInt),
});

export const MessageDeliveryReceipt = Schema.Struct({
  threadId: ThreadId,
  messageId: MessageId,
  attachment: Schema.Literals(["attached", "pending", "expired", "uncertain", "unknown"]),
  providerDelivery: Schema.Literals(["confirmed", "unknown"]),
  acknowledgement: Schema.Literal("unknown"),
  receivingRunId: Schema.optional(RunId),
  runStatus: Schema.optional(OrchestrationV2RunStatus),
  bindingHoldRecordedAt: Schema.optional(IsoDateTime),
});
