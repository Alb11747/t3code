import { EventId, TurnItemId, type MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import {
  DEFAULT_THREAD_REPORT_ON,
  type ThreadReportTo,
} from "@t3tools/contracts/threadReportTo.fork";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import type { EventSinkV2Shape } from "./EventSink.ts";
import { holdNoticePrefix } from "./HoldNotice.fork.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { isSubscriptionNotice } from "./SubscriptionNotice.fork.ts";

export const sameReportTo = (
  a: ThreadReportTo | null | undefined,
  b: ThreadReportTo | null | undefined,
) =>
  a?.threadId === b?.threadId &&
  a?.environmentId === b?.environmentId &&
  (a?.on ?? DEFAULT_THREAD_REPORT_ON) === (b?.on ?? DEFAULT_THREAD_REPORT_ON);

type Failure = {
  readonly reporterId: ThreadId;
  readonly ownerId: ThreadId;
  readonly messageId: MessageId;
  readonly reason: string;
};

export const REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX = "report-to-delivery-failed:";
export const REPORT_TO_NOTICE_MESSAGE_PREFIX = "message:report-to:";

export const DELEGATED_COMPLETION_HOLD_PREFIX = "delegated-completion-held:";

export const reportToHoldNoticePrefix = (threadId: ThreadId) =>
  `${REPORT_TO_NOTICE_MESSAGE_PREFIX}${encodeURIComponent(threadId)}:hold:`;

export const isReportToHoldNotice = (threadId: ThreadId, messageId: MessageId) =>
  messageId.startsWith(reportToHoldNoticePrefix(threadId)) ||
  messageId.startsWith(holdNoticePrefix(threadId));

export const reportToDeliveryFailureItemId = (messageId: MessageId) =>
  TurnItemId.make(`${REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX}${messageId}`);

const deliveryFailureEvent = Effect.fn("ReportToDeliveryFailure.event")(function* (
  projections: Pick<ProjectionStoreV2Shape, "findThread" | "getTurnItem">,
  threadId: ThreadId,
  messageId: MessageId,
  message: string,
) {
  const thread = yield* projections.findThread(threadId);
  if (thread == null || thread.deletedAt !== null) return;
  const id = reportToDeliveryFailureItemId(messageId);
  if ((yield* projections.getTurnItem({ threadId, itemId: id })) != null) return;
  const now = yield* DateTime.now;
  return {
    id: EventId.make(`event:${id}`),
    type: "turn-item.updated",
    threadId,
    occurredAt: now,
    payload: {
      id,
      threadId,
      runId: null,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      type: "system_notice",
      status: "completed",
      title: "Report delivery issue",
      message,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
    },
  } satisfies OrchestrationV2DomainEvent;
});

export const reportToDeliveryFailureEvent = (
  projections: Parameters<typeof deliveryFailureEvent>[0],
  input: Failure,
) =>
  deliveryFailureEvent(
    projections,
    input.reporterId,
    input.messageId,
    `The report to thread ${input.ownerId} needs attention. ${input.reason}`,
  );

export const reportToMessageDeliveryFailure = (
  projections: Parameters<typeof deliveryFailureEvent>[0],
  message: OrchestrationV2ConversationMessage,
  reason: string,
) => {
  const source = message.notification?.source;
  // The source never chose its subscribers, so a report one of them missed is no issue of its own.
  if (source?.kind !== "reporting_thread" || isSubscriptionNotice(message.id))
    return Effect.undefined;
  if (source.environmentId === undefined)
    return reportToDeliveryFailureEvent(projections, {
      reporterId: source.childThreadId,
      ownerId: message.threadId,
      messageId: message.id,
      reason,
    });
  const link = formatThreadLink(
    { environmentId: source.environmentId, threadId: source.childThreadId },
    message.linkedSender?.title,
  );
  return deliveryFailureEvent(
    projections,
    message.threadId,
    message.id,
    `The report from ${link} needs attention. ${reason}`,
  );
};

export const reportToDeliveryFailuresForMessages = Effect.fnUntraced(function* (
  projections: Parameters<typeof reportToDeliveryFailureEvent>[0],
  messages: Iterable<OrchestrationV2ConversationMessage>,
  reason: string,
) {
  const failures = [];
  for (const message of messages) {
    const event = yield* reportToMessageDeliveryFailure(projections, message, reason);
    if (event !== undefined) failures.push(event);
  }
  return failures;
});

export const recordReportToDeliveryFailure = Effect.fn("ReportToDeliveryFailure.record")(function* (
  projections: Parameters<typeof reportToDeliveryFailureEvent>[0],
  sink: Pick<EventSinkV2Shape, "write">,
  input: Failure,
) {
  const event = yield* reportToDeliveryFailureEvent(projections, input);
  if (event !== undefined) yield* sink.write({ events: [event] });
});
