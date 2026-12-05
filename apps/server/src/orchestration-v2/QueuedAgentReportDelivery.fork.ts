import {
  EventId,
  TurnItemId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import { derive, type IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import { notificationTurnItem } from "@t3tools/provider-core/server/notification";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type { EventSinkV2Shape } from "./EventSink.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { batchItemText, batchLeadPrefix } from "./AgentMessageBatch.fork.ts";
import { canDeliverReportTo, isLiveReportToRecipient } from "./DispatchModeLimit.ts";
import { recordReportToDeliveryFailure } from "./ReportToDeliveryFailure.fork.ts";
import { isPassiveInboxRun, queuedAgentReportBatch } from "./QueuedRunOrder.ts";

export function queuedRunCancellationEvents(
  projection: Pick<OrchestrationV2ThreadProjection, "nodes" | "attempts">,
  run: OrchestrationV2Run,
  now: DateTime.Utc,
): ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">> {
  const rootNode = projection.nodes.find((node) => node.id === run.rootNodeId);
  const attempt = projection.attempts.find((candidate) => candidate.id === run.activeAttemptId);
  const events: Array<Omit<OrchestrationV2DomainEvent, "id">> = [
    {
      type: "run.updated",
      threadId: run.threadId,
      runId: run.id,
      ...(run.rootNodeId === null ? {} : { nodeId: run.rootNodeId }),
      providerInstanceId: run.providerInstanceId,
      occurredAt: now,
      payload: { ...run, status: "cancelled", queuePosition: null, completedAt: now },
    },
  ];
  if (attempt !== undefined && rootNode !== undefined) {
    events.push({
      type: "run-attempt.updated",
      threadId: run.threadId,
      runId: run.id,
      nodeId: rootNode.id,
      providerInstanceId: run.providerInstanceId,
      occurredAt: now,
      payload: { ...attempt, status: "cancelled", completedAt: now },
    });
  }
  if (rootNode !== undefined) {
    events.push({
      type: "node.updated",
      threadId: run.threadId,
      runId: run.id,
      nodeId: rootNode.id,
      providerInstanceId: run.providerInstanceId,
      occurredAt: now,
      payload: { ...rootNode, status: "cancelled", completedAt: now },
    });
  }
  return events;
}

export const prepareQueuedAgentReportDelivery = Effect.fn("QueuedAgentReportDelivery.prepare")(
  function* (input: {
    readonly store: ProjectionStoreV2Shape;
    readonly sink: EventSinkV2Shape;
    readonly ids: IdAllocatorV2["Service"];
    readonly run: OrchestrationV2Run;
    readonly message: OrchestrationV2ConversationMessage;
    readonly providerText: string;
    readonly includeQueuedReports: boolean;
  }) {
    const { store, sink, ids, run, message } = input;
    const { threadId, rootNodeId, providerInstanceId, activeAttemptId } = run;
    if (activeAttemptId === null || rootNodeId === null) return undefined;
    const { runs } = yield* store.getThreadRecords(threadId, ["runs"], {
      runStatuses: ["queued"],
      ...(input.includeQueuedReports ? {} : { inboxRuns: "pending" as const }),
    });
    if (runs.length === 0) return undefined;
    const { messages } = yield* store.getThreadRecords(threadId, ["messages"], {
      messageIds: runs.map(({ userMessageId }) => userMessageId),
    });
    const leadPrefix = input.includeQueuedReports ? batchLeadPrefix(message) : "";
    let batch = queuedAgentReportBatch(
      { runs, messages },
      input.includeQueuedReports ? run : { ...run, batchQueuedReports: undefined },
      message,
      undefined,
      leadPrefix + input.providerText,
    );
    if (batch.some(({ message }) => message.notification?.source.kind === "reporting_thread")) {
      const recipient = yield* store.getThreadShell(threadId);
      const rejected: OrchestrationV2Run[] = [];
      const canIncludeReport = Effect.fnUntraced(function* (
        message: OrchestrationV2ConversationMessage,
      ) {
        const source = message.notification?.source;
        if (source?.kind !== "reporting_thread") return true;
        if (source.environmentId !== undefined)
          return recipient !== null && isLiveReportToRecipient(recipient);
        const sender = yield* store.getThreadShell(source.childThreadId);
        if (sender?.reportTo?.on === "never") return false;
        if (sender !== null && recipient !== null && canDeliverReportTo(sender, recipient))
          return true;
        yield* recordReportToDeliveryFailure(store, sink, {
          reporterId: source.childThreadId,
          ownerId: threadId,
          messageId: message.id,
          reason: "The reporting relationship changed or the owner is unavailable.",
        });
        return false;
      });
      batch = yield* Effect.filter(
        batch,
        Effect.fnUntraced(function* ({ run, message }) {
          const allowed = yield* canIncludeReport(message);
          if (!allowed && isPassiveInboxRun(run)) rejected.push(run);
          return allowed;
        }),
      );
      if (rejected.length > 0) {
        const records = yield* store.getThreadRecords(threadId, ["nodes", "attempts"], {
          nodeIds: rejected.flatMap((run) => run.rootNodeId ?? []),
          attemptIds: rejected.flatMap((run) => run.activeAttemptId ?? []),
        });
        const now = yield* DateTime.now;
        const events = yield* Effect.forEach(
          rejected.flatMap((run) => queuedRunCancellationEvents(records, run, now)),
          (event) =>
            ids.allocate
              .event({ threadId })
              .pipe(Effect.map((id) => ({ ...event, id }) as OrchestrationV2DomainEvent)),
        );
        const result = yield* sink.writeIfRunCurrent({
          threadId,
          runId: run.id,
          activeAttemptId,
          expectedStatus: "running",
          events,
        });
        if (!result.committed) return null;
      }
    }
    if (batch.length === 0) return undefined;

    const rootItem = yield* store.getTurnItem({
      threadId,
      itemId: ids.derive.userTurnItem({ messageId: message.id }),
    });
    if (rootItem === null) return undefined;
    const { nodes, attempts, subagents } = yield* store.getThreadRecords(
      threadId,
      ["nodes", "attempts", "subagents"],
      {
        nodeIds: batch.flatMap(({ run }) => (run.rootNodeId === null ? [] : [run.rootNodeId])),
        attemptIds: batch.flatMap(({ run }) =>
          run.activeAttemptId === null ? [] : [run.activeAttemptId],
        ),
        subagentRunIds: batch.flatMap(({ message }) =>
          message.delegatedCompletion === undefined
            ? []
            : [message.delegatedCompletion.parentRunId],
        ),
      },
    );
    const now = yield* DateTime.now;
    const receivingRun: OrchestrationV2Run = {
      ...run,
      batchQueuedReports: undefined,
      queuedReportMessageIds: [
        ...(run.queuedReportMessageIds ?? []),
        ...batch.map(({ message }) => message.id),
      ],
      queuedBatchMembers: [
        ...(run.queuedBatchMembers ?? []),
        ...batch.flatMap(({ run, message }) =>
          message.delegatedCompletion !== undefined ||
          message.notification?.source.kind === "reporting_thread"
            ? []
            : [{ runId: run.id, queuePosition: run.queuePosition ?? null }],
        ),
      ],
    };
    const events = yield* Effect.forEach(batch, ({ run: queued, message: report }, index) =>
      Effect.gen(function* () {
        const received = {
          threadId,
          runId: run.id,
          nodeId: rootNodeId,
          providerInstanceId,
          occurredAt: now,
        };
        return [
          ...(yield* Effect.forEach(
            queuedRunCancellationEvents({ nodes, attempts }, queued, now),
            (event) =>
              ids.allocate
                .event({ threadId })
                .pipe(Effect.map((id) => ({ ...event, id }) as OrchestrationV2DomainEvent)),
          )),
          {
            ...received,
            id: yield* ids.allocate.event({ threadId }),
            type: "message.updated",
            payload: { ...report, runId: run.id, nodeId: rootNodeId, updatedAt: now },
          },
          {
            ...received,
            id: yield* ids.allocate.event({ threadId }),
            type: "turn-item.updated",
            payload: notificationTurnItem(
              {
                id: ids.derive.userTurnItem({ messageId: report.id }),
                threadId,
                runId: run.id,
                nodeId: rootNodeId,
                providerThreadId: run.providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: rootItem.ordinal + (run.queuedReportMessageIds?.length ?? 0) + index + 1,
                status: "completed",
                title: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "user_message",
                messageId: report.id,
                text: report.text,
                attachments: report.attachments,
                createdBy: report.createdBy,
                creationSource: report.creationSource,
                scheduledTaskId: report.scheduledTaskId,
                senderThreadId: report.senderThreadId,
                linkedSender: report.linkedSender,
                inputIntent: "queued_turn",
              },
              report,
              subagents,
            ),
          },
        ] satisfies ReadonlyArray<OrchestrationV2DomainEvent>;
      }),
    );
    const result = yield* sink.writeIfRunCurrent({
      threadId,
      runId: run.id,
      activeAttemptId,
      expectedStatus: "running",
      events: [
        ...events.flat(),
        {
          id: yield* ids.allocate.event({ threadId }),
          type: "run.updated",
          threadId,
          runId: run.id,
          nodeId: rootNodeId,
          providerInstanceId,
          occurredAt: now,
          payload: receivingRun,
        },
      ],
    });
    if (!result.committed) return null;
    // The provider already has the lead text and any known sender note.
    const blocks = batch.map(({ message }) =>
      projectComposerContextForProvider({ text: batchItemText(message), records: [] }),
    );
    return { run: receivingRun, blocks, leadPrefix };
  },
);

export const restoreBatchInbox = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  terminal: Extract<OrchestrationV2DomainEvent, { type: "run.updated" }>,
  receiving: OrchestrationV2Run,
) {
  const members = receiving.queuedBatchMembers ?? [];
  if (members.length === 0) return [];
  const { threadId } = receiving;
  const { runs } = yield* store.getThreadRecords(threadId, ["runs"], {
    runIds: members.map(({ runId }) => runId),
  });
  const { messages, nodes, attempts } = yield* store.getThreadRecords(
    threadId,
    ["messages", "nodes", "attempts"],
    {
      messageIds: runs.map((run) => run.userMessageId),
      nodeIds: runs.flatMap((run) => run.rootNodeId ?? []),
      attemptIds: runs.flatMap((run) => run.activeAttemptId ?? []),
    },
  );
  const uncertain = terminal.payload.queuedBatchPromptRejected !== true;
  const events: OrchestrationV2DomainEvent[] = [];
  for (const { runId, queuePosition } of members) {
    const run = runs.find((candidate) => candidate.id === runId);
    if (run?.status !== "cancelled") continue;
    const message = messages.find((candidate) => candidate.id === run.userMessageId);
    if (message?.runId !== receiving.id) continue;
    const item = yield* store.getTurnItem({
      threadId,
      itemId: derive.userTurnItem({ messageId: message.id }),
    });
    const node = nodes.find((candidate) => candidate.id === run.rootNodeId);
    const attempt = attempts.find((candidate) => candidate.id === run.activeAttemptId);
    const { occurredAt } = terminal;
    const scope = { threadId, runId, providerInstanceId: run.providerInstanceId, occurredAt };
    const id = (kind: string) => EventId.make(`${terminal.id}:restore-batch:${runId}:${kind}`);
    events.push(
      {
        ...scope,
        id: id("run"),
        type: "run.updated",
        payload: {
          ...run,
          status: "queued",
          queuePosition,
          completedAt: null,
          ...(uncertain ? { queueHeld: true, deliveryUncertain: true } : {}),
        },
      },
      {
        ...scope,
        id: id("message"),
        type: "message.updated",
        payload: { ...message, runId, nodeId: run.rootNodeId, updatedAt: occurredAt },
      },
    );
    if (node !== undefined)
      events.push({
        ...scope,
        id: id("node"),
        nodeId: node.id,
        type: "node.updated",
        payload: { ...node, status: "pending", completedAt: null },
      });
    if (attempt !== undefined)
      events.push({
        ...scope,
        id: id("attempt"),
        type: "run-attempt.updated",
        payload: { ...attempt, status: "pending", completedAt: null },
      });
    if (
      item?.runId === receiving.id &&
      (item.type === "user_message" || item.type === "notification")
    )
      events.push({
        ...scope,
        id: id("item"),
        type: "turn-item.updated",
        payload: {
          ...item,
          runId,
          nodeId: run.rootNodeId,
          providerThreadId: run.providerThreadId,
          status: "pending",
          startedAt: null,
          completedAt: null,
          updatedAt: occurredAt,
        },
      });
  }
  if (uncertain && events.length > 0) {
    const { occurredAt } = terminal;
    events.push({
      id: EventId.make(`${terminal.id}:batch-delivery-uncertain`),
      type: "turn-item.updated",
      threadId,
      runId: receiving.id,
      occurredAt,
      payload: {
        id: TurnItemId.make(`batch-delivery-uncertain:${receiving.id}`),
        threadId,
        runId: receiving.id,
        nodeId: receiving.rootNodeId,
        providerThreadId: receiving.providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 0,
        status: "completed",
        type: "system_notice",
        title: "Inbox delivery unconfirmed",
        message:
          "Check whether the provider read the held inbox messages. Use Send now to resend an item, or remove it from the queue.",
        startedAt: occurredAt,
        completedAt: occurredAt,
        updatedAt: occurredAt,
      },
    });
  }
  return events;
});
