import {
  CommandId,
  MessageId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2ServerCommand,
  type ThreadId,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FiberSet from "effect/FiberSet";
import { isActiveRun } from "./CommandPolicy.ts";
import { COMPACTION_BACKLOG_FAILURE_CODE } from "./CompactionBacklog.fork.ts";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

/**
 * `sent` goes out with its full history. `held` waits for the queue to resume, and `refused` for
 * someone to send it, because the sender limited how many messages may wait.
 */
type UncompactedOutcome = "sent" | "held" | "refused";

const endOf = (compaction: OrchestrationV2Run | undefined) =>
  compaction?.status === "failed" || compaction?.status === "completed"
    ? "failed"
    : compaction?.status === "interrupted"
      ? "was stopped"
      : "did not finish";

/** Why a message waits, or went out, without the compaction it asked for. */
function uncompactedReason(
  compaction: OrchestrationV2Run | undefined,
  outcome: UncompactedOutcome,
) {
  if (outcome === "sent")
    return `The compaction before this message ${endOf(compaction)}, so the message goes out with the thread's full history.`;
  return outcome === "refused"
    ? "The compaction before this message was refused because more messages wait than its sender allowed. The message stays in the queue until someone sends or removes it."
    : `The compaction before this message ${endOf(compaction)}. The message stays in the queue until the queue is resumed, and then goes out with the thread's full history.`;
}

/** One per compaction: a later outcome replaces the earlier one. */
function uncompactedNotice(
  compaction: OrchestrationV2Run,
  outcome: UncompactedOutcome,
  now: DateTime.Utc,
): Omit<Extract<OrchestrationV2DomainEvent, { type: "turn-item.updated" }>, "id"> {
  const { threadId, providerInstanceId, rootNodeId: nodeId, providerThreadId } = compaction;
  // A run that never started shows no items of its own.
  const runId = compaction.startedAt === null ? null : compaction.id;
  return {
    type: "turn-item.updated",
    threadId,
    ...(runId === null ? {} : { runId }),
    ...(runId === null || nodeId === null ? {} : { nodeId }),
    providerInstanceId,
    occurredAt: now,
    payload: {
      id: derive.runSignalTurnItem({ runId: compaction.id, signal: "uncompacted-message" }),
      type: "system_notice",
      level: "warning",
      threadId,
      runId,
      nodeId: runId === null ? null : nodeId,
      providerThreadId: runId === null ? null : providerThreadId,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "completed",
      title: outcome === "sent" ? "Message sent without compaction" : "Message still waiting",
      message: uncompactedReason(compaction, outcome),
      startedAt: now,
      completedAt: now,
      updatedAt: now,
    },
  };
}

/** The orchestrator's side of a message whose compaction ended without success. */
export const makeUncompactedMessages = Effect.fnUntraced(function* <E, W, D>({
  projectionStore,
  projectionError,
  compactionSucceeded,
  writeSystemEvents,
  dispatch,
}: {
  readonly projectionStore: ProjectionStoreV2Shape;
  readonly projectionError: (threadId: ThreadId, cause: unknown) => E;
  readonly compactionSucceeded: (
    threadId: ThreadId,
    messageId: MessageId,
    runs: ReadonlyArray<OrchestrationV2Run>,
  ) => Effect.Effect<boolean, E>;
  readonly writeSystemEvents: (
    events: ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">>,
  ) => Effect.Effect<void, W>;
  readonly dispatch: (command: OrchestrationV2ServerCommand) => Effect.Effect<unknown, D>;
}) {
  /** The compaction `waiting` was sent behind, and whether it can still run. */
  const prerequisiteCompaction = Effect.fn("UncompactedMessage.prerequisiteCompaction")(function* (
    waiting: OrchestrationV2Run,
  ) {
    const { threadId, afterCompactionMessageId: messageId } = waiting;
    if (messageId === undefined) return { state: "none" as const, run: undefined };
    // Read by message: the queue's own read leaves out completed runs that ended long ago.
    const {
      runs: [run],
    } = yield* projectionStore
      .getThreadRecords(threadId, ["runs"], { runForMessageId: messageId })
      .pipe(Effect.mapError((cause) => projectionError(threadId, cause)));
    if (run === undefined) return { state: "ended" as const, run };
    if (run.status === "queued" || isActiveRun(run)) return { state: "pending" as const, run };
    if (yield* compactionSucceeded(threadId, messageId, [run]))
      return { state: "succeeded" as const, run };
    return {
      state: (yield* wasCompactionRefused(run)) ? ("refused" as const) : ("ended" as const),
      run,
    };
  });

  /** The sender's own limit on waiting messages stopped this compaction. */
  const wasCompactionRefused = Effect.fnUntraced(function* (compaction: OrchestrationV2Run) {
    const { id, threadId, status, maxPendingMessages } = compaction;
    if (status !== "cancelled" || maxPendingMessages === undefined) return false;
    const { turnItems } = yield* projectionStore
      .getThreadRecords(threadId, ["turnItems"], {
        turnItemRunIds: [id],
        turnItemTypes: ["error"],
      })
      .pipe(Effect.mapError((cause) => projectionError(threadId, cause)));
    return turnItems.some(
      (item) => item.type === "error" && item.failure.code === COMPACTION_BACKLOG_FAILURE_CODE,
    );
  });

  const uncompactedNotices = yield* FiberSet.make();
  /** Tells the agent that sent `waiting`, once: a later outcome repeats the command and is dropped. */
  const notifyUncompactedSender = Effect.fn("UncompactedMessage.notifyUncompactedSender")(
    function* (
      waiting: OrchestrationV2Run,
      compaction: OrchestrationV2Run | undefined,
      outcome: UncompactedOutcome,
    ) {
      const { threadId, userMessageId } = waiting;
      const senderThreadId = (yield* projectionStore.getMessagesById(threadId, [
        userMessageId,
      ])).get(userMessageId)?.senderThreadId;
      if (senderThreadId === undefined || senderThreadId === threadId) return;
      const sender = yield* projectionStore.getThreadShell(senderThreadId);
      if (sender === null || sender.archivedAt !== null) return;
      const key = `uncompacted:${threadId}:${userMessageId}`;
      const reason = uncompactedReason(compaction, outcome);
      yield* dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`server:${key}`),
        threadId: senderThreadId,
        messageId: MessageId.make(`message:${key}`),
        text: `About your message ${userMessageId} to thread ${threadId}: ${reason}`,
        notification: {
          source: { kind: "system" },
          outcome: "updated",
          summary:
            outcome === "sent" ? "Message sent without compaction" : "Message waits in the queue",
        },
        attachments: [],
        // A message that went out needs nothing from its sender.
        ...(outcome === "sent" ? { inboxOnly: true as const } : {}),
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
    },
    (effect, { threadId }): Effect.Effect<void> =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Failed to tell a sender about a compaction", { threadId, cause }),
        ),
        // The caller's mode limits say nothing about the sender's thread.
        Effect.provideService(DispatchModeLimit, undefined),
        // The sender's thread has its own lock, which this thread's must not wait for.
        FiberSet.run(uncompactedNotices),
        Effect.asVoid,
      ),
  );

  /** A message whose compaction ended without success goes out with its full history. */
  const releaseUncompacted = Effect.fn("UncompactedMessage.releaseUncompacted")(function* (
    waiting: OrchestrationV2Run,
    compaction: OrchestrationV2Run | undefined,
  ) {
    const now = yield* DateTime.now;
    yield* writeSystemEvents([
      {
        type: "run.updated",
        threadId: waiting.threadId,
        runId: waiting.id,
        providerInstanceId: waiting.providerInstanceId,
        occurredAt: now,
        payload: {
          ...waiting,
          afterCompactionMessageId: undefined,
          keepFullHistory: true,
          queueHeld: false,
        },
      },
      ...(compaction === undefined ? [] : [uncompactedNotice(compaction, "sent", now)]),
    ]);
    yield* notifyUncompactedSender(waiting, compaction, "sent");
  });

  /** Stop and the sender's own limit keep a message held after its compaction ended. */
  const noteHeldUncompacted = Effect.fn("UncompactedMessage.noteHeldUncompacted")(function* (
    compaction: OrchestrationV2Run,
  ) {
    const { threadId } = compaction;
    const { runs } = yield* projectionStore.getThreadRecords(threadId, ["runs"], {
      runStatuses: ["queued"],
    });
    const waiting = runs.filter((run) => run.afterCompactionMessageId === compaction.userMessageId);
    if (
      waiting.length === 0 ||
      (yield* compactionSucceeded(threadId, compaction.userMessageId, [compaction]))
    )
      return;
    const limited = yield* wasCompactionRefused(compaction);
    const held = waiting.filter((run) => run.queueHeld === true || limited);
    if (held.length === 0) return;
    const outcome = limited ? "refused" : "held";
    yield* writeSystemEvents([uncompactedNotice(compaction, outcome, yield* DateTime.now)]);
    for (const run of held) {
      // Stop already ended a delegated follow-up's task, and its parent was told.
      if (!limited && run.delegatedTaskId !== undefined) continue;
      yield* notifyUncompactedSender(run, compaction, outcome);
    }
  });

  return { prerequisiteCompaction, releaseUncompacted, noteHeldUncompacted };
});
