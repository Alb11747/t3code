import { assert } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";

import type { SeedFinishedChild } from "./DelegatedTaskHold.fork.testkit.ts";
import { DispatchModeLimit, type DispatchModeRefusal } from "./DispatchModeLimit.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";

/**
 * A child whose run ended before its result reached a parent moves to a new coordinator; the
 * result, its wake and the task then belong to the new parent, and the old one hears nothing.
 * Moved back once that result is read, the child's result is not sent a second time.
 */
export const verifyReparentedChildReportsToNewParent = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
    const now = yield* DateTime.now;
    const { parentThreadId, childThreadId } = yield* seed("reparented-child", {
      parentBusy: false,
    });
    const previous = yield* orchestrator.getThreadProjection(parentThreadId);
    const task = previous.subagents.find((row) => row.childThreadId === childThreadId)!;
    const newParentThreadId = ThreadId.make("thread:reparented-child-new-parent");
    const newParentRunId = RunId.make("run:reparented-child-new-parent");
    const newProviderThreadId = ProviderThreadId.make("provider-thread:reparented-child-new");
    yield* orchestrator.dispatch({
      type: "thread.create",
      createdBy: "user",
      creationSource: "web",
      commandId: CommandId.make("command:reparented-child:new-parent"),
      threadId: newParentThreadId,
      projectId: previous.thread.projectId,
      title: "New coordinator",
      modelSelection: previous.thread.modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
    });
    const { delegatedCompletion: _cohort, ...previousRun } = previous.runs[0]!;
    const newParentRun = {
      ...previousRun,
      id: newParentRunId,
      threadId: newParentThreadId,
      providerThreadId: newProviderThreadId,
      userMessageId: MessageId.make("message:reparented-child:new-parent"),
      rootNodeId: null,
      status: "completed" as const,
      completedAt: now,
    };
    yield* eventSink.write({
      // A reconcile write, so no run reaction races the move.
      commandId: CommandId.make("command:runtime-reconcile:reparented-child-new-parent"),
      events: [
        {
          id: EventId.make("event:reparented-child:new-parent-provider-thread"),
          type: "provider-thread.updated",
          threadId: newParentThreadId,
          occurredAt: now,
          payload: {
            ...previous.providerThreads[0]!,
            id: newProviderThreadId,
            appThreadId: newParentThreadId,
          },
        },
        {
          id: EventId.make("event:reparented-child:new-parent-run"),
          type: "run.updated",
          threadId: newParentThreadId,
          runId: newParentRunId,
          occurredAt: now,
          payload: newParentRun,
        },
        // A queued turn that never started has no provider thread to wake.
        {
          id: EventId.make("event:reparented-child:new-parent-queued-run"),
          type: "run.updated",
          threadId: newParentThreadId,
          runId: RunId.make("run:reparented-child-new-parent-queued"),
          occurredAt: now,
          payload: {
            ...newParentRun,
            id: RunId.make("run:reparented-child-new-parent-queued"),
            ordinal: newParentRun.ordinal + 1,
            providerThreadId: null,
            userMessageId: MessageId.make("message:reparented-child:new-parent-queued"),
            status: "queued",
            startedAt: null,
            completedAt: null,
          },
        },
      ],
    });

    const refused = yield* Effect.flip(
      orchestrator.reparentSubagent({ childThreadId, parentThreadId: childThreadId }),
    );
    assert.equal(refused.reason, "invalid");
    // A caller below the old parent's modes cannot take its subagent.
    const refusal = yield* Ref.make<DispatchModeRefusal | undefined>(undefined);
    yield* Effect.flip(
      orchestrator
        .reparentSubagent({
          childThreadId,
          parentThreadId: newParentThreadId,
          callerThreadId: newParentThreadId,
        })
        .pipe(
          Effect.provideService(DispatchModeLimit, {
            runtimeMode: "auto",
            interactionMode: "default",
            refused: refusal,
          }),
        ),
    );
    assert.equal((yield* Ref.get(refusal))?.threadId, parentThreadId);

    const moved = yield* orchestrator.reparentSubagent({
      childThreadId,
      parentThreadId: newParentThreadId,
    });
    assert.deepEqual(moved, { previousParentThreadId: parentThreadId, taskIds: [task.id] });
    const child = yield* orchestrator.getThreadProjection(childThreadId);
    assert.equal(child.thread.lineage.parentThreadId, newParentThreadId);
    assert.equal(child.thread.lineage.rootThreadId, newParentThreadId);
    assert.isUndefined(
      (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
        (row) => row.id === task.id,
      ),
    );

    // The former parent no longer owns the task, so its cancel stops nothing.
    const staleCancel = yield* Effect.flip(
      orchestrator.cancelDelegatedTask({
        parentThreadId,
        taskId: task.id,
        command: {
          type: "thread.stop",
          threadId: childThreadId,
          commandId: CommandId.make("command:reparented-child:stale-cancel"),
        },
        stopDescendants: () => Effect.void,
      }),
    );
    assert.equal(staleCancel._tag, "OrchestratorCommandRejectedError");

    yield* orchestrator.recoverDelegatedTasks;
    const adopted = yield* orchestrator.getThreadProjection(newParentThreadId);
    const adoptedTask = adopted.subagents.find((row) => row.id === task.id)!;
    assert.equal(adoptedTask.status, "completed");
    assert.equal(adoptedTask.runId, newParentRunId);
    assert.deepEqual(
      adopted.runs.find((run) => run.id === newParentRunId)?.delegatedCompletion?.delivery?.taskIds,
      [task.id],
    );
    let wake = yield* requests.take;
    while (wake.threadId !== newParentThreadId) wake = yield* requests.take;
    assert.equal(wake.delegatedCompletion?.parentRunId, newParentRunId);
    const resultTargets = Effect.map(
      orchestrator.getThreadProjection(childThreadId),
      ({ contextTransfers }) =>
        contextTransfers
          .filter((transfer) => transfer.type === "subagent_result")
          .map((transfer) => transfer.targetThreadId),
    );
    assert.deepEqual(yield* resultTargets, [newParentThreadId]);

    // Once the new parent has read the result, the child can move back without resending it.
    yield* eventSink.write({
      commandId: CommandId.make("command:runtime-reconcile:reparented-child-read"),
      events: [
        {
          id: EventId.make("event:reparented-child:read"),
          type: "subagent.updated",
          threadId: newParentThreadId,
          runId: newParentRunId,
          nodeId: task.id,
          driver: adoptedTask.driver,
          occurredAt: now,
          payload: {
            ...adoptedTask,
            completionDelivery: { state: "acknowledged", observedByRunId: newParentRunId },
          },
        },
      ],
    });
    yield* orchestrator.reparentSubagent({ childThreadId, parentThreadId });
    yield* orchestrator.recoverDelegatedTasks;
    const returned = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === task.id,
    )!;
    assert.equal(returned.status, "completed");
    assert.deepEqual(returned.completedAt, adoptedTask.completedAt);
    assert.deepEqual(yield* resultTargets, [newParentThreadId]);
  });
