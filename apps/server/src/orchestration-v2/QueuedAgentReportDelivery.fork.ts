import { EventId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import { derive, type IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import { notificationTurnItem } from "@t3tools/provider-core/server/notification";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type { EventSinkV2Shape } from "./EventSink.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { batchItemText } from "./AgentMessageBatch.fork.ts";
import {
  canDeliverReportTo,
  findLocalHoldRecipient,
  isLiveReportToRecipient,
} from "./DispatchModeLimit.ts";
import { parseClaudeHoldNotice, waitNoticeTooEarly } from "./HoldNotice.fork.ts";
import { claudeHoldNoticeIsStale } from "./HoldNoticeStale.fork.ts";
import { coalesceInboxReports, inboxTextPreview } from "./ReportInboxBatch.fork.ts";
import {
  isReportToHoldNotice,
  reportToHoldNoticePrefix,
  recordReportToDeliveryFailure,
} from "./ReportToDeliveryFailure.fork.ts";
import { activeCodexHoldNotice, CODEX_HOLD_KEY } from "./CodexHoldNotice.fork.ts";
import { receivingTurnAccepted } from "./ProviderTurnAcceptance.fork.ts";
import { isSubscriptionNotice } from "./SubscriptionNotice.fork.ts";
import { subscriptionNoticeAllowed, unreadOwnerReport } from "./ThreadSubscriptions.fork.ts";
import {
  fitQueuedBatch,
  isPassiveInboxRun,
  queuedAgentReportBatch,
  queuedBatchDelivery,
} from "./QueuedRunOrder.ts";

// The replacement summary omits the cut prompt's notifications. Count their
// bodies before sizing history, then admit only those runs at prompt preparation.
export const restoredInboxText = Effect.fn("QueuedAgentReportDelivery.restoredInboxText")(
  function* (
    store: ProjectionStoreV2Shape,
    threadId: OrchestrationV2Run["threadId"],
    runIds: ReadonlyArray<OrchestrationV2Run["id"]>,
    leadPrefix: string,
  ) {
    const { runs } = yield* store.getThreadRecords(threadId, ["runs"], {
      runIds,
      runStatuses: ["queued"],
      inboxRuns: "pending",
    });
    if (runs.length === 0) return [];
    const messages = yield* store.getMessagesById(
      threadId,
      runs.map((member) => member.userMessageId),
    );
    return [leadPrefix, ...Array.from(messages.values(), batchItemText)];
  },
);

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

/** The completed agent_fyi notification a delivered direct FYI becomes. */
export const agentFyiNotification = (
  report: Pick<OrchestrationV2ConversationMessage, "linkedSender" | "senderThreadId" | "text">,
  senderTitle: string | undefined,
) => ({
  source: {
    kind: "agent_fyi" as const,
    threadId: report.linkedSender?.threadId ?? report.senderThreadId,
    environmentId: report.linkedSender?.environmentId,
  },
  outcome: "updated" as const,
  summary: report.linkedSender?.title.trim() || senderTitle || report.senderThreadId || "FYI",
  detail: report.text,
  preview: inboxTextPreview(report.text),
});

export const prepareQueuedAgentReportDelivery = Effect.fn("QueuedAgentReportDelivery.prepare")(
  function* (input: {
    readonly store: ProjectionStoreV2Shape;
    readonly sink: EventSinkV2Shape;
    readonly ids: IdAllocatorV2["Service"];
    readonly run: OrchestrationV2Run;
    readonly message: OrchestrationV2ConversationMessage;
    readonly providerText: string;
    /** Added before `providerText` once another message joins it. */
    readonly leadPrefix: string;
    readonly includeQueuedReports: boolean;
    readonly sizedHandoff?: boolean;
    readonly restoredInboxRunIds?: ReadonlyArray<OrchestrationV2Run["id"]>;
  }) {
    const runIds = input.sizedHandoff ? input.restoredInboxRunIds : undefined;
    if (input.sizedHandoff && !runIds?.length) return undefined;
    const { store, sink, ids, run, message, leadPrefix } = input;
    const { threadId, rootNodeId, providerInstanceId, activeAttemptId } = run;
    if (activeAttemptId === null || rootNodeId === null) return undefined;
    const { runs } = yield* store.getThreadRecords(threadId, ["runs"], {
      runStatuses: ["queued"],
      ...(runIds ? { runIds } : {}),
      ...(input.includeQueuedReports && !runIds ? {} : { inboxRuns: "pending" as const }),
    });
    if (runs.length === 0) return undefined;
    const { messages } = yield* store.getThreadRecords(threadId, ["messages"], {
      messageIds: runs.map(({ userMessageId }) => userMessageId),
    });
    const leadText = leadPrefix + input.providerText;
    let batch = queuedAgentReportBatch(
      { runs, messages },
      input.includeQueuedReports ? run : { ...run, batchQueuedReports: undefined },
      message,
      undefined,
      leadText,
    );
    const checkedAt = yield* DateTime.now;
    if (
      batch.some(
        ({ run, message }) =>
          waitNoticeTooEarly(run, checkedAt) ||
          message.notification?.source.kind === "reporting_thread" ||
          parseClaudeHoldNotice(message.id) !== undefined,
      )
    ) {
      const recipient = yield* store.getThreadShell(threadId);
      const rejected: OrchestrationV2Run[] = [];
      const checkReport = Effect.fnUntraced(function* (
        queued: OrchestrationV2Run,
        message: OrchestrationV2ConversationMessage,
      ) {
        // A restart loses the timer that drops an ended wait's notice, to a task's parent too.
        // An unreadable child thread must not block the owner's turn.
        const ended = yield* claudeHoldNoticeIsStale(store, message.id).pipe(
          Effect.orElseSucceed(() => undefined),
        );
        if (ended === true) return false;
        const source = message.notification?.source;
        if (source?.kind !== "reporting_thread") return true;
        if (isSubscriptionNotice(message.id))
          return yield* subscriptionNoticeAllowed(
            message,
            recipient,
            store.getThreadShell,
            store.subscriptionLinkAllowed,
          );
        if (source.environmentId !== undefined)
          return recipient !== null && isLiveReportToRecipient(recipient);
        const sender = yield* store.getThreadShell(source.childThreadId);
        const operationalHold = isReportToHoldNotice(source.childThreadId, message.id);
        if (
          sender !== null &&
          recipient !== null &&
          (operationalHold
            ? (yield* findLocalHoldRecipient(sender, store.getThreadShell)) === recipient.id
            : canDeliverReportTo(sender, recipient))
        ) {
          const prefix = reportToHoldNoticePrefix(source.childThreadId);
          return (
            !message.id.startsWith(prefix + CODEX_HOLD_KEY) ||
            (yield* activeCodexHoldNotice(
              store,
              source.childThreadId,
              message.id.slice(prefix.length),
            ))
          );
        }
        if (sender !== null && recipient !== null) {
          const report = yield* unreadOwnerReport(store, recipient, sender, message);
          if (report) {
            // A regular queued notice is converted at queue start under the thread lock.
            // Leave it there without reporting a delivery failure to its source.
            if (!isPassiveInboxRun(queued)) return false;
            return { ...message, text: report.text, notification: report.notification };
          }
        }
        if (sender?.reportTo?.on === "never" && !operationalHold) return false;
        yield* recordReportToDeliveryFailure(store, sink, {
          reporterId: source.childThreadId,
          ownerId: threadId,
          messageId: message.id,
          reason: "The reporting relationship changed or the owner is unavailable.",
        });
        return false;
      });
      const allowedBatch: Array<(typeof batch)[number]> = [];
      let changed = false;
      for (const entry of batch) {
        const allowed = yield* checkReport(entry.run, entry.message);
        if (!allowed && isPassiveInboxRun(entry.run)) rejected.push(entry.run);
        if (!allowed || waitNoticeTooEarly(entry.run, checkedAt)) continue;
        if (allowed === true) allowedBatch.push(entry);
        else {
          changed = true;
          allowedBatch.push({ ...entry, message: allowed });
        }
      }
      if (changed || allowedBatch.length < batch.length)
        batch = fitQueuedBatch(run, message, leadText, allowedBatch);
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
          message.delegatedCompletion !== undefined
            ? []
            : [{ runId: run.id, queuePosition: run.queuePosition ?? null }],
        ),
      ],
    };
    const ordered = queuedBatchDelivery(run, message, batch)!;
    const leadPosition = ordered.findIndex((entry) => entry.id === message.id);
    const lead = ordered[leadPosition]!;
    const delivery = ordered.filter((entry) => entry.id !== message.id);
    const mergedLead = lead !== message ? lead : undefined;
    const deliveredById = new Map(delivery.map((report) => [report.id, report]));
    const senderTitles = new Map(
      yield* Effect.forEach(
        new Set(
          batch.flatMap(({ run, message }) =>
            isPassiveInboxRun(run) &&
            message.notification === undefined &&
            message.senderThreadId !== undefined
              ? [message.senderThreadId]
              : [],
          ),
        ),
        (id) => store.getThreadShell(id).pipe(Effect.map((thread) => [id, thread?.title] as const)),
      ),
    );
    const positions = new Map(ordered.map((report, index) => [report.id, index]));
    const eventsByMessage = new Map(
      yield* Effect.forEach(batch, ({ run: queued, message: report }) =>
        Effect.gen(function* () {
          const received = {
            threadId,
            runId: run.id,
            nodeId: rootNodeId,
            providerInstanceId,
            occurredAt: now,
          };
          const delivered = deliveredById.get(report.id);
          const notification =
            delivered !== undefined &&
            isPassiveInboxRun(queued) &&
            delivered.notification === undefined &&
            delivered.delegatedCompletion === undefined &&
            delivered.creationSource === "mcp"
              ? agentFyiNotification(
                  report,
                  report.senderThreadId === undefined
                    ? undefined
                    : senderTitles.get(report.senderThreadId),
                )
              : delivered?.notification;
          return [
            report.id,
            [
              ...(yield* Effect.forEach(
                queuedRunCancellationEvents(
                  { nodes, attempts },
                  queued.delegatedTaskId === undefined
                    ? queued
                    : { ...queued, joinedRunId: run.id },
                  now,
                ),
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
              ...(delivered === undefined
                ? []
                : [
                    {
                      ...received,
                      id: yield* ids.allocate.event({ threadId }),
                      type: "turn-item.updated" as const,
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
                          ordinal:
                            rootItem.ordinal +
                            (run.queuedReportMessageIds?.length ?? 0) +
                            (positions.get(report.id) ?? 0) +
                            1,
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
                        { ...delivered, notification },
                        subagents,
                      ),
                    },
                  ]),
            ] satisfies ReadonlyArray<OrchestrationV2DomainEvent>,
          ] as const;
        }),
      ),
    );
    const result = yield* sink.writeIfRunCurrent({
      threadId,
      runId: run.id,
      activeAttemptId,
      expectedStatus: "running",
      ...(leadPosition > 0 ? { moveTurnItemToEnd: rootItem.id } : {}),
      events: [
        ...[...eventsByMessage]
          .filter(([id]) => !positions.has(id))
          .flatMap(([, events]) => events),
        ...(yield* Effect.forEach(ordered, (entry) =>
          Effect.gen(function* () {
            if (entry.id !== message.id) return eventsByMessage.get(entry.id) ?? [];
            if (leadPosition === 0 && mergedLead?.notification === undefined) return [];
            return [
              {
                id: yield* ids.allocate.event({ threadId }),
                type: "turn-item.updated" as const,
                threadId,
                runId: run.id,
                nodeId: rootNodeId,
                providerInstanceId,
                occurredAt: now,
                payload:
                  rootItem.type === "notification" && mergedLead?.notification !== undefined
                    ? { ...rootItem, ...mergedLead.notification, updatedAt: now }
                    : { ...rootItem, updatedAt: now },
              },
            ];
          }),
        )).flat(),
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
    const blocks = delivery.map((message) =>
      projectComposerContextForProvider({ text: batchItemText(message), records: [] }),
    );
    return {
      run: receivingRun,
      blocks,
      leadPrefix,
      ...(leadPosition > 0 ? { blocksBeforeLead: leadPosition } : {}),
      ...(mergedLead === undefined
        ? {}
        : {
            leadText: projectComposerContextForProvider({
              text: batchItemText(mergedLead),
              records: [],
            }),
          }),
    };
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
  const isReportTo = (message: OrchestrationV2ConversationMessage) =>
    message.notification?.source.kind === "reporting_thread" && !isSubscriptionNotice(message.id);
  // Only a fresh session replaces a kept batch. Check the cut prompt before this
  // update marks it rejected: an unconfirmed report already warned its sender.
  const cut =
    !uncertain && messages.some(isReportTo)
      ? yield* store.getRun(threadId, receiving.id)
      : undefined;
  const restoreReports =
    cut?.continuedBatchMembers !== undefined && (yield* receivingTurnAccepted(store, cut));
  let restoredFoldedFyi = false;
  for (const { runId, queuePosition } of members) {
    const run = runs.find((candidate) => candidate.id === runId);
    if (run?.status !== "cancelled") continue;
    const message = messages.find((candidate) => candidate.id === run.userMessageId);
    if (message?.runId !== receiving.id) continue;
    if (isReportTo(message) && !restoreReports) continue;
    const item = yield* store.getTurnItem({
      threadId,
      itemId: derive.userTurnItem({ messageId: message.id }),
    });
    restoredFoldedFyi ||= run.inboxOnly === true && item === null;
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
          joinedRunId: undefined,
          ...(uncertain
            ? { queueHeld: true, outageHeld: undefined, deliveryUncertain: true }
            : // FyiFlush arms a returned FYI's deadline again only when the update releases it.
              run.inboxOnly === true && run.inboxFlushAt !== undefined
              ? { queueHeld: false, outageHeld: undefined }
              : {}),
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
  if (restoredFoldedFyi) {
    const restored = new Set(
      events.flatMap((event) => (event.type === "message.updated" ? [event.payload.id] : [])),
    );
    const messageIds = [
      receiving.userMessageId,
      ...(receiving.queuedReportMessageIds ?? []),
    ].filter((id) => !restored.has(id));
    const byId = yield* store.getMessagesById(threadId, messageIds);
    const messages = messageIds.flatMap((id) => byId.get(id) ?? []);
    for (const message of coalesceInboxReports(messages, receiving.userMessageId)) {
      if (message.notification?.source.kind !== "reporting_thread") continue;
      const id = derive.userTurnItem({ messageId: message.id });
      const item = yield* store.getTurnItem({ threadId, itemId: id });
      if (
        item?.type !== "notification" ||
        item.runId !== receiving.id ||
        item.fyiCount === undefined
      )
        continue;
      const {
        fyiCount: _fyiCount,
        detail: _detail,
        completedTurns: _completedTurns,
        ...original
      } = item;
      events.push({
        id: EventId.make(`${terminal.id}:restore-batch-report:${id}`),
        type: "turn-item.updated",
        threadId,
        runId: receiving.id,
        occurredAt: terminal.occurredAt,
        payload: { ...original, ...message.notification, updatedAt: terminal.occurredAt },
      });
    }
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
