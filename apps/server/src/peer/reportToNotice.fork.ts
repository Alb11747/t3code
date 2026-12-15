import {
  CommandId,
  MessageId,
  OrchestrationV2Notification,
  type RunId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";

export const HOLD_CONFIRMATION_PREFIX = "peer-hold-confirm:";
export const PENDING_HOLD_PREFIX = "message:report-to:peer-pending-hold:";
export const expirePeerHoldCommandId = (runId: RunId) =>
  CommandId.make(`server:peer-hold-expire:${runId}`);

export const ReportToNotice = Schema.Struct({
  messageId: MessageId,
  /** Pending holds expire silently. Only the reporter can confirm a hold at its deadline. */
  holdPhase: Schema.optional(Schema.Literals(["pending", "confirmed"])),
  inboxOnly: Schema.optional(Schema.Literal(true)),
  /** A timed FYI: the owner's server starts a turn this long after receipt if none starts. */
  flushAfterMs: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
  text: Schema.String.check(Schema.isMaxLength(32 * 1024)),
  outcome: OrchestrationV2Notification.fields.outcome,
  summary: TrimmedNonEmptyString,
  preview: OrchestrationV2Notification.fields.preview,
});
