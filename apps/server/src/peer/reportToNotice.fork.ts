import { MessageId, OrchestrationV2Notification, TrimmedNonEmptyString } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

export const ReportToNotice = Schema.Struct({
  messageId: MessageId,
  inboxOnly: Schema.optional(Schema.Literal(true)),
  text: Schema.String.check(Schema.isMaxLength(32 * 1024)),
  outcome: OrchestrationV2Notification.fields.outcome,
  requiresAnswer: OrchestrationV2Notification.fields.requiresAnswer,
  summary: TrimmedNonEmptyString,
  preview: OrchestrationV2Notification.fields.preview,
});
