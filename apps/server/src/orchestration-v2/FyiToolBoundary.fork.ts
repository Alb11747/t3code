import {
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type ThreadId,
} from "@t3tools/contracts";
import { notificationTurnItem } from "@t3tools/provider-core/server/notification";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { batchItemText, isBatchableAgentMessage } from "./AgentMessageBatch.fork.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  agentFyiNotification,
  queuedRunCancellationEvents,
} from "./QueuedAgentReportDelivery.fork.ts";
import { isExpiredFyi } from "./FyiInbox.fork.ts";
import { isPassiveInboxRun } from "./QueuedRunOrder.ts";
import { compareInboxArrival } from "./ReportInboxBatch.fork.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

/** A direct agent FYI: no report, hold notice, completion, schedule, command or attachment. */
const isOrdinaryFyi = (
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage | undefined,
): message is OrchestrationV2ConversationMessage =>
  isPassiveInboxRun(run) &&
  run.queueHeld !== true &&
  run.boundaryOffer === undefined &&
  run.freshContext !== true &&
  run.keepFullHistory !== true &&
  run.afterCompactionMessageId === undefined &&
  run.outputSchema === undefined &&
  run.delegatedTaskId === undefined &&
  message !== undefined &&
  message.createdBy === "agent" &&
  message.creationSource === "mcp" &&
  message.notification === undefined &&
  message.delegatedCompletion === undefined &&
  message.scheduledTaskId === undefined &&
  isBatchableAgentMessage(message);

/** Ordinary FYIs in arrival order, up to the first that would overflow `maxChars`. */
export function selectBoundaryFyis(
  runs: ReadonlyArray<OrchestrationV2Run>,
  messages: ReadonlyMap<
    OrchestrationV2ConversationMessage["id"],
    OrchestrationV2ConversationMessage
  >,
  maxChars: number,
) {
  const candidates = runs
    .flatMap((run) => {
      const message = messages.get(run.userMessageId);
      return isOrdinaryFyi(run, message) ? [{ run, message, block: batchItemText(message) }] : [];
    })
    .toSorted((a, b) => compareInboxArrival(a.message, b.message));
  const selected: typeof candidates = [];
  let size = 0;
  for (const candidate of candidates) {
    const next = size + (selected.length === 0 ? 0 : 2) + candidate.block.length;
    if (next > maxChars) break;
    selected.push(candidate);
    size = next;
  }
  return selected;
}

type BoundaryFyi = ReturnType<typeof selectBoundaryFyis>[number];

const epochOf = (at: DateTime.Utc | undefined) =>
  at === undefined ? undefined : DateTime.toEpochMillis(at);

const withoutHold = (run: OrchestrationV2Run): OrchestrationV2Run => {
  const { queueHeld: _held, deliveryUncertain: _uncertain, ...rest } = run;
  return rest;
};

const make = Effect.gen(function* () {
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const store = yield* ProjectionStore.ProjectionStoreV2;
  const sink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;

  const withIds = (
    threadId: ThreadId,
    events: ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">>,
  ) =>
    Effect.forEach(events, (event) =>
      ids.allocate
        .event({ threadId })
        .pipe(Effect.map((id) => ({ ...event, id }) as OrchestrationV2DomainEvent)),
    );

  /**
   * The claimed FYIs this claim still owns, read under the lock: the run unconfirmed exactly as it
   * left it and the message at the claimed text and revision. A person can edit, cancel or send an
   * unconfirmed FYI meanwhile; then neither settlement touches it.
   */
  const stillOwned = Effect.fnUntraced(function* (
    threadId: ThreadId,
    claimed: ReadonlyArray<BoundaryFyi>,
  ) {
    const { runs } = yield* store.getThreadRecords(threadId, ["runs"], {
      runIds: claimed.map(({ run }) => run.id),
    });
    const messages = yield* store.getMessagesById(
      threadId,
      claimed.map(({ message }) => message.id),
    );
    const owned = claimed.flatMap((claim) => {
      const current = runs.find((run) => run.id === claim.run.id);
      const message = messages.get(claim.message.id);
      return current !== undefined &&
        current.status === "queued" &&
        current.inboxOnly === true &&
        current.queueHeld === true &&
        current.deliveryUncertain === true &&
        current.userMessageId === claim.run.userMessageId &&
        current.queuePosition === claim.run.queuePosition &&
        epochOf(current.inboxExpiresAt) === epochOf(claim.run.inboxExpiresAt) &&
        epochOf(current.inboxFlushAt) === epochOf(claim.run.inboxFlushAt) &&
        message !== undefined &&
        message.text === claim.message.text &&
        epochOf(message.updatedAt) === epochOf(claim.message.updatedAt)
        ? [{ current, message }]
        : [];
    });
    if (owned.length < claimed.length)
      yield* Effect.logWarning("orchestration-v2.fyi-tool-boundary.changed-during-handoff", {
        threadId,
        unsettled: claimed.length - owned.length,
      });
    return owned;
  });

  /** Proven never returned to the CLI: back to pending with its original position and deadline. */
  const restore = Effect.fn("FyiToolBoundary.restore")(function* (
    threadId: ThreadId,
    claimed: ReadonlyArray<BoundaryFyi>,
  ) {
    const owned = yield* stillOwned(threadId, claimed);
    if (owned.length === 0) return;
    const now = yield* DateTime.now;
    yield* sink.write({
      events: yield* withIds(
        threadId,
        owned.map(({ current }) => ({
          type: "run.updated" as const,
          threadId,
          runId: current.id,
          ...(current.rootNodeId === null ? {} : { nodeId: current.rootNodeId }),
          providerInstanceId: current.providerInstanceId,
          occurredAt: now,
          // An explicit release, so FyiFlush rearms the deadline (see mayChangeEligibility).
          payload: { ...withoutHold(current), queueHeld: false },
        })),
      ),
    });
  });

  /** Returned to the CLI: the FYI becomes the completed agent_fyi item at this boundary. */
  const commit = Effect.fn("FyiToolBoundary.commit")(function* (
    threadId: ThreadId,
    target: OrchestrationV2Run,
    claimed: ReadonlyArray<BoundaryFyi>,
  ) {
    const owned = yield* stillOwned(threadId, claimed);
    if (owned.length === 0 || target.rootNodeId === null) return;
    const { nodes, attempts } = yield* store.getThreadRecords(threadId, ["nodes", "attempts"], {
      nodeIds: owned.flatMap(({ current }) => current.rootNodeId ?? []),
      attemptIds: owned.flatMap(({ current }) => current.activeAttemptId ?? []),
    });
    const now = yield* DateTime.now;
    for (const { current, message } of owned) {
      const sender =
        message.linkedSender === undefined && message.senderThreadId !== undefined
          ? yield* store.getThreadShell(message.senderThreadId)
          : null;
      const scope = {
        threadId,
        runId: target.id,
        nodeId: target.rootNodeId,
        providerInstanceId: target.providerInstanceId,
        occurredAt: now,
      };
      const itemId = ids.derive.userTurnItem({ messageId: message.id });
      // Not a batch member or prompt report: restoring the original prompt cannot replay it.
      yield* sink.write({
        moveTurnItemToEnd: itemId,
        events: yield* withIds(threadId, [
          ...queuedRunCancellationEvents({ nodes, attempts }, withoutHold(current), now),
          {
            ...scope,
            type: "message.updated",
            payload: { ...message, runId: target.id, nodeId: target.rootNodeId, updatedAt: now },
          },
          {
            ...scope,
            type: "turn-item.updated",
            payload: notificationTurnItem(
              {
                id: itemId,
                threadId,
                runId: target.id,
                nodeId: target.rootNodeId,
                providerThreadId: target.providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 0,
                status: "completed",
                title: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "user_message",
                messageId: message.id,
                text: message.text,
                attachments: message.attachments,
                createdBy: message.createdBy,
                creationSource: message.creationSource,
                scheduledTaskId: message.scheduledTaskId,
                senderThreadId: message.senderThreadId,
                linkedSender: message.linkedSender,
                inputIntent: "queued_turn",
              },
              {
                ...message,
                notification: agentFyiNotification(message, sender?.title),
              },
              [],
            ),
          },
        ]),
      });
    }
  });

  const claim: ProviderContinuationRequests.ClaimBoundaryFyis = Effect.fn("FyiToolBoundary.claim")(
    function* (input) {
      const { threadId } = input;
      const claimed = yield* threadCommands
        .withLock(
          threadId,
          Effect.gen(function* () {
            if (input.stillWanted?.() === false) return;
            const thread = yield* store.getThreadShell(threadId);
            if (thread === null || thread.archivedAt !== null || thread.deletedAt !== null) return;
            const target = yield* store.getRun(threadId, input.runId);
            if (
              target === undefined ||
              target.status !== "running" ||
              target.activeAttemptId === null ||
              target.rootNodeId === null
            )
              return;
            const { providerTurns } = yield* store.getThreadRecords(threadId, ["providerTurns"], {
              providerTurnIds: [input.providerTurnId],
            });
            const turn = providerTurns.find((row) => row.id === input.providerTurnId);
            if (turn?.status !== "running" || turn.runAttemptId !== target.activeAttemptId) return;
            if (
              (yield* store.hasRunInterruptRequest(threadId, target.id)) ||
              (yield* store.hasUnpairedRunInterruptRequest(
                threadId,
                ids.derive.runSignalTurnItem({ runId: target.id, signal: "interrupt-request" }),
                ids.derive.runSignalTurnItem({ runId: target.id, signal: "interrupt-result" }),
              ))
            )
              return;
            const { runs } = yield* store.getThreadRecords(threadId, ["runs"], {
              runStatuses: ["queued"],
              inboxRuns: "pending",
            });
            if (runs.length === 0) return;
            const messages = yield* store.getMessagesById(
              threadId,
              runs.map((run) => run.userMessageId),
            );
            const now = yield* DateTime.now;
            const selected = selectBoundaryFyis(
              runs.filter((run) => !isExpiredFyi(run, now)),
              messages,
              input.maxChars,
            );
            if (selected.length === 0) return;
            // Unconfirmed until settled: neither a prompt, a deadline flush nor a restart replays it.
            const result = yield* sink.writeIfRunCurrent({
              threadId,
              runId: target.id,
              activeAttemptId: target.activeAttemptId,
              expectedStatus: "running",
              events: yield* withIds(
                threadId,
                selected.map(({ run }) => ({
                  type: "run.updated" as const,
                  threadId,
                  runId: run.id,
                  ...(run.rootNodeId === null ? {} : { nodeId: run.rootNodeId }),
                  providerInstanceId: run.providerInstanceId,
                  occurredAt: now,
                  payload: { ...run, queueHeld: true, deliveryUncertain: true },
                })),
              ),
            });
            if (!result.committed) return;
            return { target, selected };
          }),
        )
        .pipe(Effect.uninterruptible);
      if (claimed === undefined) return undefined;
      let settled = false;
      const settle = (outcome: "handed_off" | "not_handed_off") =>
        Effect.suspend(() => {
          if (settled) return Effect.void;
          settled = true;
          return threadCommands
            .withLock(
              threadId,
              outcome === "handed_off"
                ? commit(threadId, claimed.target, claimed.selected)
                : restore(threadId, claimed.selected),
            )
            .pipe(
              Effect.uninterruptible,
              // A failed settlement leaves the FYIs unconfirmed: visible, never replayed.
              Effect.catchCause((cause) =>
                Effect.logWarning("orchestration-v2.fyi-tool-boundary.settle-failed", {
                  threadId,
                  outcome,
                  cause,
                }),
              ),
            );
        });
      return {
        text: claimed.selected.map(({ block }) => block).join("\n\n"),
        count: claimed.selected.length,
        settle,
      };
    },
    (effect, input) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.fyi-tool-boundary.claim-failed", {
            threadId: input.threadId,
            cause,
          }).pipe(Effect.as(undefined)),
        ),
      ),
  );

  if (requests.serveBoundaryFyis !== undefined) yield* requests.serveBoundaryFyis(claim);
  return { claim };
});

export const layer = Layer.effectDiscard(make);
