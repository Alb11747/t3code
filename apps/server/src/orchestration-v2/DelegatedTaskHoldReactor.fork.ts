import {
  CommandId,
  MessageId,
  claudeHoldWaitStatus,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
  type ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { reportLabel } from "@t3tools/provider-core/server/notification";
import * as KeyedLock from "@t3tools/shared/KeyedLock";

import { forkParked } from "../serverActivation.ts";
import { routerHoldOutcome } from "../provider/ClaudeKeepWarm.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  REPORT_TO_CHANGED_ITEM_PREFIX,
  quotaWaitNoticeCommandId,
} from "./ReportToDeliveryFailure.fork.ts";

/**
 * Tells an owner when a child's prompt is held in its queue or its provider expects a long wait.
 */
export class DelegatedTaskHoldReactor extends Context.Service<
  DelegatedTaskHoldReactor,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    readonly handle: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/DelegatedTaskHoldReactor.fork/DelegatedTaskHoldReactor") {}

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;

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

  const wakeOwnerForUsageHold = Effect.fnUntraced(function* (item: OrchestrationV2TurnItem) {
    if (
      item.type !== "system_notice" ||
      item.keepWarm === undefined ||
      (item.status !== "running" && !item.keepWarm.interruptedByRestart) ||
      item.keepWarm.released ||
      item.runId === null ||
      item.providerTurnId === null
    )
      return;
    const { thread: child, runs } = yield* projections.getThreadRecords(item.threadId, ["runs"], {
      runIds: [item.runId],
    });
    const run = runs[0];
    const recovered = item.keepWarm.interruptedByRestart === true;
    // ReportToNotices owns delivery for configured owners, including remote ones.
    if (run === undefined || child.reportTo != null || (!recovered && run.activeAttemptId === null))
      return;
    const {
      providerTurns: [turn],
    } = yield* projections.getThreadRecords(item.threadId, ["providerTurns"], {
      providerTurnIds: [item.providerTurnId],
    });
    if (
      turn?.startedAt == null ||
      (!recovered && (turn.status !== "running" || turn.runAttemptId !== run.activeAttemptId)) ||
      (item.keepWarm.quotaWaitSince !== undefined &&
        Date.parse(item.keepWarm.quotaWaitSince) < DateTime.toEpochMillis(turn.startedAt))
    )
      return;
    // The initial delegated run inherits its task identity from the child's fork point.
    const taskId =
      run.delegatedTaskId ??
      (child.forkedFrom?.type === "node" ? child.forkedFrom.nodeId : undefined);
    const ownerId = child.lineage.parentThreadId;
    if (
      taskId === undefined ||
      ownerId === null ||
      child.lineage.relationshipToParent !== "subagent"
    )
      return;
    const { thread: owner, subagents } = yield* projections.getThreadRecords(
      ownerId,
      ["subagents"],
      {
        subagentIds: [taskId],
      },
    );
    const task = subagents[0];
    if (
      owner.archivedAt !== null ||
      owner.deletedAt !== null ||
      task?.origin !== "app_owned" ||
      task.childThreadId !== child.id ||
      (!recovered && task.result !== null) ||
      task.completionDelivery?.state === "disposed"
    )
      return;
    const outcome = routerHoldOutcome(child.id, item.keepWarm);
    const status = claudeHoldWaitStatus(item.keepWarm);
    yield* engine
      .dispatch({
        type: "message.dispatch",
        commandId: quotaWaitNoticeCommandId(item.id),
        threadId: ownerId,
        messageId: MessageId.make(
          recovered
            ? `message:delegated-task-quota-recovery:${item.id}`
            : `message:delegated-task-held:usage:${item.id}`,
        ),
        text: recovered
          ? `Delegated task ${task.id} in thread ${child.id} was ${status} before a server restart. ${outcome.reason} Check the thread for its current state.`
          : `Delegated task ${task.id} in thread ${child.id} is ${status}. ${outcome.reason} The next router release or check is at ${item.keepWarm.releaseAt}. ${outcome.next}`,
        notification: {
          source: { kind: "delegated_task", taskIds: [task.id], childThreadId: child.id },
          outcome: "updated",
          summary: recovered
            ? `Delegated task was ${status} before restart`
            : `Delegated task is ${status}`,
        },
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      })
      .pipe(Effect.catchTags({ OrchestratorCommandIdConflictError: () => Effect.void }));
  });

  const handle: DelegatedTaskHoldReactor["Service"]["handle"] = Effect.fnUntraced(
    function* (event) {
      if (event.type === "turn-item.updated") {
        if (event.payload.id.startsWith(REPORT_TO_CHANGED_ITEM_PREFIX)) {
          for (const item of yield* projections.getOpenQuotaWaits(event.threadId))
            yield* wakeOwnerForUsageHold(item);
        } else {
          yield* wakeOwnerForUsageHold(event.payload);
        }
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

  const start: DelegatedTaskHoldReactor["Service"]["start"] = Effect.fn(
    "DelegatedTaskHoldReactor.start",
  )(function* () {
    // Keyed by owner, so a busy owner's lock delays only its own wakes.
    const ownerReactions = yield* KeyedLock.makeRunner<ThreadId>();
    const events = yield* engine.domainEventsFromNow.pipe(Effect.orDie);
    yield* forkParked(
      Stream.runForEach(events, (event) =>
        event.type === "subagent.updated"
          ? ownerReactions.run(event.payload.threadId, handle(event))
          : event.type === "turn-item.updated" &&
              event.payload.type === "system_notice" &&
              (event.payload.keepWarm !== undefined ||
                event.payload.id.startsWith(REPORT_TO_CHANGED_ITEM_PREFIX))
            ? ownerReactions.run(event.threadId, handle(event))
            : Effect.void,
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("delegated task hold event stream failed", { cause }),
        ),
      ),
    );
    yield* forkParked(
      Effect.gen(function* () {
        for (const item of yield* projections.getOpenQuotaWaits()) {
          yield* wakeOwnerForUsageHold(item).pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("recovering a delegated quota wait notice failed", { cause }),
            ),
          );
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("reading delegated quota waits for recovery failed", { cause }),
        ),
      ),
    );
  });

  return { start, handle } satisfies DelegatedTaskHoldReactor["Service"];
});

export const layer = Layer.effect(DelegatedTaskHoldReactor, make);
