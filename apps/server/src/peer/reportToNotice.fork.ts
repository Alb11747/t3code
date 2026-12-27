import { IsoDateTime, MessageId, TrimmedNonEmptyString } from "@t3tools/contracts/baseSchemas";
import { OrchestrationV2Notification } from "@t3tools/contracts/orchestrationV2";
import * as Schema from "effect/Schema";

export const ReportToNotice = Schema.Struct({
  messageId: MessageId,
  completedAt: Schema.optional(IsoDateTime),
  ownerNoticeId: Schema.optional(MessageId),
  inboxOnly: Schema.optional(Schema.Literal(true)),
  /** A timed FYI: the owner's server starts a turn this long after receipt if none starts. */
  flushAfterMs: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
  text: Schema.String.check(Schema.isMaxLength(32 * 1024)),
  outcome: OrchestrationV2Notification.fields.outcome,
  summary: TrimmedNonEmptyString,
  preview: OrchestrationV2Notification.fields.preview,
});
