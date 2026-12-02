import {
  EventId,
  TurnItemId,
  type MessageId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import type { EventSinkV2Shape } from "./EventSink.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

type Failure = {
  readonly reporterId: ThreadId;
  readonly ownerId: ThreadId;
  readonly messageId: MessageId;
  readonly reason: string;
};

export const REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX = "report-to-delivery-failed:";
export const REPORT_TO_NOTICE_MESSAGE_PREFIX = "message:report-to:";

export const reportToDeliveryFailureItemId = (messageId: MessageId) =>
  TurnItemId.make(`${REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX}${messageId}`);

export const reportToDeliveryFailureEvent = Effect.fn("ReportToDeliveryFailure.event")(function* (
  projections: Pick<ProjectionStoreV2Shape, "findThread" | "getTurnItem">,
  input: Failure,
) {
  const { reporterId: threadId, ownerId, messageId, reason } = input;
  const reporter = yield* projections.findThread(threadId);
  if (reporter == null || reporter.deletedAt !== null) return;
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
      message: `The report to thread ${ownerId} needs attention. ${reason}`,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
    },
  } satisfies OrchestrationV2DomainEvent;
});

export const reportToDeliveryFailuresForMessages = Effect.fnUntraced(function* (
  projections: Parameters<typeof reportToDeliveryFailureEvent>[0],
  messages: Iterable<OrchestrationV2ConversationMessage>,
  reason: string,
) {
  const failures = [];
  for (const message of messages) {
    const source = message.notification?.source;
    if (source?.kind !== "reporting_thread") continue;
    const event = yield* reportToDeliveryFailureEvent(projections, {
      reporterId: source.childThreadId,
      ownerId: message.threadId,
      messageId: message.id,
      reason,
    });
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
