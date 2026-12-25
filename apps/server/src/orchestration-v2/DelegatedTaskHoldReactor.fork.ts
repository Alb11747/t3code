import {
  DELEGATED_ROUTER_PAUSE_PREFIX,
  routerWorkQuotaNotice,
  routerWorkQuotaReset,
} from "./RouterQuotaPause.fork.ts";
import { CommandId, MessageId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { resolveFyiFlushDelayMs } from "@t3tools/contracts/fyiFlush.fork";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { reportLabel } from "@t3tools/provider-core/server/notification";
import * as KeyedLock from "@t3tools/shared/KeyedLock";

import { forkParked } from "../serverActivation.ts";
import * as ServerSettingsService from "../serverSettings.ts";
import {
  activeCodexHold,
  cancelQueuedCodexHoldNotices,
  CODEX_HOLD_STATUSES,
  codexHoldKey,
  DELEGATED_HOLD_PREFIX,
  describeCodexHold,
} from "./CodexHoldNotice.fork.ts";
import { delegatedOwner } from "./DelegatedRunOwner.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

/**
 * Tells an owner when a child's prompt is held in its queue or its provider expects a long wait.
 */
export class DelegatedTaskHoldReactor extends Context.Service<
  DelegatedTaskHoldReactor,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    readonly recover: () => Effect.Effect<void>;
    readonly handle: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/DelegatedTaskHoldReactor.fork/DelegatedTaskHoldReactor") {}

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const holdReactions = yield* KeyedLock.make<ThreadId>();
  // Narrow layers without settings keep every notice immediate.
  const settings = yield* Effect.serviceOption(ServerSettingsService.ServerSettingsService);
  // Fork: usage notices are timed FYIs; a zero delay keeps them immediate.
  const usageNoticeDelivery = Effect.fnUntraced(function* (ownerId: ThreadId) {
    if (settings._tag === "None") return {};
    const owner = yield* projections.getThread(ownerId);
    const delayMs = resolveFyiFlushDelayMs(
      yield* settings.value.getSettings,
      owner.projectId,
      "hold",
    );
    return delayMs === 0
      ? {}
      : {
          inboxOnly: true as const,
          inboxFlushAt: DateTime.add(yield* DateTime.now, { milliseconds: delayMs }),
        };
  });

  const noticeKey = Effect.fnUntraced(function* (ownerThreadId: ThreadId, base: string) {
    for (let generation = 1; ; generation++) {
      const key = generation === 1 ? base : `${base}:${generation}`;
      const { messages } = yield* projections.getThreadRecords(ownerThreadId, ["messages"], {
        messageIds: [MessageId.make(`message:delegated-task-held:${key}`)],
      });
      const runId = messages[0]?.runId;
      if (runId == null) return key;
      const { runs } = yield* projections.getThreadRecords(ownerThreadId, ["runs"], {
        runIds: [runId],
      });
      if (runs[0]?.status !== "cancelled") return key;
    }
  });

  const wakeOwner = Effect.fn("DelegatedTaskHoldReactor.wakeOwner")(function* (
    task: OrchestrationV2Subagent,
  ) {
    const childThreadId = task.childThreadId;
    if (childThreadId === null) return;
    const { runs } = yield* projections.getThreadRecords(childThreadId, ["runs"], {
      runStatuses: ["queued"],
    });
    const held = runs.find((run) => run.delegatedTaskId === task.id && run.queueHeld === true);
    if (held === undefined) return;
    const { messages } = yield* projections.getThreadRecords(childThreadId, ["messages"], {
      messageIds: [held.userMessageId],
      messageRoles: ["user"],
    });
    // An owner that sent into an already-held queue read so in its send receipt.
    const createdHeld =
      DateTime.toEpochMillis(task.startedAt ?? task.updatedAt) ===
      DateTime.toEpochMillis(task.updatedAt);
    if (createdHeld && messages[0]?.senderThreadId === task.threadId) return;
    const owner = yield* projections.getThread(task.threadId);
    if (owner.archivedAt !== null || owner.deletedAt !== null) return;
    // Retry a cancelled notice under a new key when the same run is held again.
    const key = yield* noticeKey(task.threadId, `${task.id}:${held.id}`);
    const label = reportLabel(task.title?.trim() || task.prompt);
    yield* engine.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`server:delegated-task-held:${key}`),
      threadId: task.threadId,
      messageId: MessageId.make(`message:delegated-task-held:${key}`),
      text: `Delegated task ${task.id} has not run: its message is held in the queue of thread ${childThreadId}. T3 holds a thread's queue when the thread is stopped (task_cancel on another of its tasks stops it too) or its provider fails. A person's message or Resume in that thread releases it. You can release it too: a t3_thread_send with mode "restart" to that thread runs ahead of the hold, and once that run completes the held agent messages follow, unless a person's own message is also held there. If the task is no longer needed, cancel it with task_cancel; otherwise restart the thread or tell the user it is waiting.`,
      notification: {
        source: { kind: "delegated_task", taskIds: [task.id], childThreadId },
        outcome: "updated",
        summary: `Delegated task${label === undefined ? "" : ` "${label}"`} is held`,
      },
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "server",
    });
  });

  const reconcileCodexHold = Effect.fn("DelegatedTaskHoldReactor.reconcileCodexHold")(function* (
    threadId: ThreadId,
    runId: RunId,
  ) {
    const {
      thread: child,
      runs: [run],
    } = yield* projections.getThreadRecords(threadId, ["runs"], {
      runIds: [runId],
    });
    if (run === undefined) return;
    const destination = yield* delegatedOwner(projections, child, run);
    if (destination === undefined) return;
    const { ownerId, task } = destination;
    const hold =
      task.result === null && task.completionDelivery?.state !== "disposed"
        ? activeCodexHold(run)
        : undefined;
    const key = codexHoldKey(run.id, hold);
    const messageId = MessageId.make(DELEGATED_HOLD_PREFIX + key);
    yield* cancelQueuedCodexHoldNotices(
      projections,
      engine,
      ownerId,
      DELEGATED_HOLD_PREFIX + codexHoldKey(run.id),
      hold === undefined ? [] : [messageId],
    );
    if (hold === undefined) return;
    yield* engine.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`server:delegated-task-held:${key}`),
      threadId: ownerId,
      messageId,
      ...(yield* usageNoticeDelivery(ownerId)),
      text: `Delegated task ${task.id} in thread ${child.id} is held. ${describeCodexHold(hold)}`,
      notification: {
        source: { kind: "delegated_task", taskIds: [task.id], childThreadId: child.id },
        outcome: "updated",
        summary: "Delegated task is waiting on Codex",
      },
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "server",
    });
  });

  const handle: DelegatedTaskHoldReactor["Service"]["handle"] = Effect.fnUntraced(
    function* (event) {
      if (event.type === "run.updated" && event.payload.codexUsageHold !== undefined) {
        yield* holdReactions.withLock(
          event.threadId,
          reconcileCodexHold(event.threadId, event.payload.id),
        );
        return;
      }
      if (event.type === "turn-item.updated" && event.payload.type === "error") {
        const { failure } = event.payload;
        const reset = routerWorkQuotaReset(failure);
        if (reset === undefined || event.payload.runId === null) return;
        const {
          thread,
          runs: [run],
        } = yield* projections.getThreadRecords(event.threadId, ["runs"], {
          runIds: [event.payload.runId],
        });
        if (run === undefined || event.payload.nodeId !== run.rootNodeId) return;
        const owner = yield* delegatedOwner(projections, thread, run);
        if (
          !owner ||
          owner.task.result !== null ||
          owner.task.completionDelivery?.state === "disposed"
        )
          return;
        yield* engine.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`server:delegated-router-quota-pause:${run.id}`),
          messageId: MessageId.make(`${DELEGATED_ROUTER_PAUSE_PREFIX}${run.id}`),
          threadId: owner.ownerId,
          ...(yield* usageNoticeDelivery(owner.ownerId)),
          text: `Delegated task ${owner.task.id} in thread ${thread.id} ${routerWorkQuotaNotice(failure, reset, thread.id)}`,
          notification: {
            source: { kind: "delegated_task", taskIds: [owner.task.id], childThreadId: thread.id },
            outcome: "updated",
            summary: "Delegated task is paused until its quota resets",
          },
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
        });
        return;
      }
      if (event.type !== "subagent.updated") return;
      const task = event.payload;
      if (
        task.origin !== "app_owned" ||
        task.status !== "idle" ||
        task.result !== null ||
        task.completionDelivery?.state === "disposed"
      )
        return;
      yield* wakeOwner(task);
    },
    (effect, event) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("telling the owner of a held delegated task failed", {
            threadId: event.threadId,
            cause,
          }),
        ),
      ),
  );

  const recover = Effect.fn("DelegatedTaskHoldReactor.recover")(
    function* () {
      const threadIds = yield* projections.getRecoveryThreadIds("codex-usage-holds");
      for (const threadId of threadIds) {
        const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], {
          runStatuses: CODEX_HOLD_STATUSES,
        });
        for (const run of runs) {
          if (activeCodexHold(run) !== undefined) {
            yield* holdReactions.withLock(threadId, reconcileCodexHold(threadId, run.id)).pipe(
              Effect.catchCause((cause) =>
                Effect.logWarning("Recovering a delegated Codex hold notice failed", {
                  threadId,
                  cause,
                }),
              ),
            );
          }
        }
      }
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("Recovering delegated Codex holds failed", { cause }),
    ),
  );

  const start: DelegatedTaskHoldReactor["Service"]["start"] = Effect.fn(
    "DelegatedTaskHoldReactor.start",
  )(function* () {
    // Keyed by owner, so a busy owner's lock delays only its own wakes.
    const ownerReactions = yield* KeyedLock.makeRunner<ThreadId>();
    const events = yield* engine.domainEventsFromNow().pipe(Effect.orDie);
    yield* forkParked(
      Stream.runForEach(events, (event) =>
        event.type === "subagent.updated"
          ? ownerReactions.run(event.payload.threadId, handle(event))
          : (event.type === "turn-item.updated" &&
                event.payload.type === "error" &&
                routerWorkQuotaReset(event.payload.failure) !== undefined) ||
              (event.type === "run.updated" && event.payload.codexUsageHold !== undefined)
            ? ownerReactions.run(event.threadId, handle(event))
            : Effect.void,
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("delegated task hold event stream failed", { cause }),
        ),
      ),
    );
    yield* forkParked(recover());
  });

  return { start, handle, recover } satisfies DelegatedTaskHoldReactor["Service"];
});

export const layer = Layer.effect(DelegatedTaskHoldReactor, make);
