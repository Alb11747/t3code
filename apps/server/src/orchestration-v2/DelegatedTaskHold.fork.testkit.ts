import { assert } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProviderThreadId,
  ProviderTurnId,
  type NodeId,
  type OrchestrationV2StoredEvent,
  type OrchestrationV2ThreadProjection,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import { ServerActivation } from "../serverActivation.ts";
import { CommandReceiptStoreV2, layer as commandReceiptLayer } from "./CommandReceiptStore.ts";
import { quotaWaitNoticeCommandId } from "./ReportToDeliveryFailure.fork.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as DelegatedTaskHoldReactor from "./DelegatedTaskHoldReactor.fork.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

/** Seeds a parent whose delegated child has finished its original task. */
export type SeedFinishedChild<E, R> = (
  name: string,
  options: { readonly parentBusy: boolean },
) => Effect.Effect<{ readonly parentThreadId: ThreadId; readonly childThreadId: ThreadId }, E, R>;

const waitForTask = (afterSequence: number, taskId: NodeId, status: string) =>
  Effect.gen(function* () {
    const eventSink = yield* EventSink.EventSinkV2;
    const stored = yield* eventSink.stream({ afterSequence, eventType: "subagent.updated" }).pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "subagent.updated" &&
          stored.event.payload.id === taskId &&
          stored.event.payload.status === status,
      ),
      Stream.take(1),
      Stream.runHead,
    );
    return Option.getOrThrow(stored) satisfies OrchestrationV2StoredEvent;
  });

// A client (no sender thread) sends a follow-up that queues behind the child's running turn;
// Stop on the child, as task_cancel on another of its tasks does, then holds it.
const holdClientFollowUp = <E, R>(
  seed: SeedFinishedChild<E, R>,
  name: string,
  options: { readonly parentBusy: boolean },
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const { parentThreadId, childThreadId } = yield* seed(name, options);
    yield* orchestrator.recoverDelegatedTasks;
    const send = (text: string, senderThreadId?: ThreadId) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        createdBy: "agent",
        creationSource: "mcp",
        commandId: CommandId.make(`command:${name}:${text}`),
        threadId: childThreadId,
        ...(senderThreadId === undefined ? {} : { senderThreadId }),
        messageId: MessageId.make(`message:${name}:${text}`),
        text,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
      });
    yield* send("active", parentThreadId);
    yield* send("from-client");
    const before = yield* orchestrator.getThreadProjection(childThreadId);
    const active = before.runs.find((run) => run.ordinal === 2)!;
    const queued = before.runs.find((run) => run.ordinal === 3)!;
    assert.equal(queued.status, "queued");
    const taskId = queued.delegatedTaskId!;
    const stopSequence = yield* eventSink.latestSequence();
    yield* orchestrator.dispatch({
      type: "thread.stop",
      threadId: childThreadId,
      commandId: CommandId.make(`command:${name}:stop`),
    });
    const held = yield* waitForTask(stopSequence, taskId, "idle");
    return { parentThreadId, childThreadId, active, queued, taskId, held };
  });

const heldWakes = (projection: Pick<OrchestrationV2ThreadProjection, "messages">, taskId: NodeId) =>
  projection.messages.filter(
    (message) =>
      message.notification?.source.kind === "delegated_task" &&
      message.notification.source.taskIds.includes(taskId),
  );

export const verifyHeldFollowUpWakesOwner = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const reactor = yield* DelegatedTaskHoldReactor.DelegatedTaskHoldReactor;
    const { parentThreadId, childThreadId, taskId, held } = yield* holdClientFollowUp(
      seed,
      "held-client-followup",
      { parentBusy: true },
    );
    yield* reactor.handle(held.event);
    // A changed task timestamp during the same hold sends nothing more.
    if (held.event.type !== "subagent.updated") throw new Error("Expected a held task update");
    yield* reactor.handle({
      ...held.event,
      payload: {
        ...held.event.payload,
        updatedAt: DateTime.add(held.event.payload.updatedAt, { seconds: 1 }),
      },
    });
    const parent = yield* orchestrator.getThreadProjection(parentThreadId);
    const wakes = heldWakes(parent, taskId);
    assert.equal(wakes.length, 1);
    assert.include(wakes[0]!.text, `queue of thread ${childThreadId}`);
    assert.include(wakes[0]!.text, "task_cancel");
    const wakeRun = parent.runs.find((run) => run.userMessageId === wakes[0]!.id)!;
    assert.equal(wakeRun.status, "queued");

    // A person's message releases the queue and runs ahead of the follow-up.
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      threadId: childThreadId,
      commandId: CommandId.make("command:held-client-followup:resume"),
      messageId: MessageId.make("message:held-client-followup:resume"),
      text: "Run this first.",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "queue_after_active" },
    });
    const ownerRun = parent.runs.find((run) => run.status === "running")!;
    const now = yield* DateTime.now;
    const endedSequence = yield* eventSink.latestSequence();
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event:held-client-followup-owner-ended"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: ownerRun.id,
          occurredAt: now,
          payload: { ...ownerRun, status: "completed", completedAt: now },
        },
      ],
    });
    yield* eventSink.stream({ afterSequence: endedSequence, eventType: "run.updated" }).pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "run.updated" &&
          stored.event.payload.id === wakeRun.id &&
          stored.event.payload.status === "cancelled",
      ),
      Stream.take(1),
      Stream.runDrain,
    );
    const stopSequence = yield* eventSink.latestSequence();
    yield* orchestrator.dispatch({
      type: "thread.stop",
      threadId: childThreadId,
      commandId: CommandId.make("command:held-client-followup:stop-again"),
    });
    const heldAgain = yield* waitForTask(stopSequence, taskId, "idle");
    yield* reactor.handle(heldAgain.event);
    const after = yield* orchestrator.getThreadProjection(parentThreadId);
    const second = heldWakes(after, taskId).find((message) => message.id !== wakes[0]!.id);
    assert.isDefined(second);
    assert.notEqual(
      after.runs.find((run) => run.userMessageId === second?.id)?.status,
      "cancelled",
    );
  }).pipe(
    // As server.ts wires it.
    Effect.provide(DelegatedTaskHoldReactor.layer.pipe(Layer.provide(ProjectionStore.layer))),
  );

export const verifyHoldBeforeActivation = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.scoped(
    Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const reactor = yield* DelegatedTaskHoldReactor.DelegatedTaskHoldReactor;
      const activation = yield* Deferred.make<void>();
      yield* reactor
        .start()
        .pipe(Effect.provideService(ServerActivation, Deferred.await(activation)));
      const { parentThreadId, taskId } = yield* holdClientFollowUp(seed, "held-before-activation", {
        parentBusy: true,
      });
      const afterSequence = yield* eventSink.latestSequence();
      yield* Deferred.succeed(activation, undefined);
      yield* eventSink.stream({ afterSequence, eventType: "message.updated" }).pipe(
        Stream.filter(
          ({ event }) =>
            event.type === "message.updated" &&
            event.threadId === parentThreadId &&
            event.payload.notification?.source.kind === "delegated_task" &&
            event.payload.notification.source.taskIds.includes(taskId),
        ),
        Stream.take(1),
        Stream.runDrain,
      );
    }),
  ).pipe(Effect.provide(DelegatedTaskHoldReactor.layer.pipe(Layer.provide(ProjectionStore.layer))));

export const verifyUsageHoldWakesOwner = <E, R>(
  seed: SeedFinishedChild<E, R>,
  options?: { readonly recover: true },
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const reactor = yield* DelegatedTaskHoldReactor.DelegatedTaskHoldReactor;
    const fixture = options?.recover ? "recovered-quota-wait" : "delegated-usage-hold";
    const { parentThreadId, childThreadId } = yield* seed(fixture, {
      parentBusy: true,
    });
    yield* orchestrator.recoverDelegatedTasks;
    const messageId = MessageId.make(`message:${fixture}:child`);
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`command:${fixture}:child`),
      threadId: childThreadId,
      messageId,
      senderThreadId: parentThreadId,
      text: "Run the checks.",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    // This fixture simulates the hold directly. Do not start its fake turn when another test drains effects.
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    yield* outbox.cancelUnsettled({
      threadId: childThreadId,
      effectTypes: ["provider-turn.start"],
      reason: "The test simulates the usage hold without starting a provider turn.",
    });
    const child = yield* orchestrator.getThreadProjection(childThreadId);
    const run = child.runs.find((row) => row.userMessageId === messageId)!;
    assert.isDefined(run.delegatedTaskId);
    const now = yield* DateTime.now;
    const releaseAt = DateTime.formatIso(DateTime.add(now, { seconds: 30 }));
    const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 4 }));
    const providerTurnId = ProviderTurnId.make(`provider-turn:${fixture}`);
    const providerThreadId =
      run.providerThreadId ?? ProviderThreadId.make(`provider-thread:${fixture}`);
    yield* eventSink.write({
      events: [
        {
          id: EventId.make(`event:${fixture}:provider-turn`),
          type: "provider-turn.updated",
          threadId: childThreadId,
          occurredAt: now,
          payload: {
            id: providerTurnId,
            providerThreadId,
            nodeId: run.rootNodeId!,
            runAttemptId: run.activeAttemptId,
            nativeTurnRef: null,
            ordinal: 1,
            status: "running",
            startedAt: now,
            completedAt: null,
          },
        },
      ],
    });
    const quotaWaitSince = DateTime.formatIso(now);
    const hold = {
      id: EventId.make(`event:${fixture}:opened`),
      type: "turn-item.updated" as const,
      threadId: childThreadId,
      runId: run.id,
      occurredAt: now,
      payload: {
        id: TurnItemId.make(`item:${fixture}:opened`),
        threadId: childThreadId,
        runId: run.id,
        nodeId: run.rootNodeId,
        providerThreadId,
        providerTurnId,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 10,
        type: "system_notice" as const,
        status: "running" as const,
        title: "Usage hold",
        message: "Usage hold",
        startedAt: now,
        completedAt: null,
        updatedAt: now,
        keepWarm: {
          kind: "pin" as const,
          protectedReserve: true as const,
          releaseAt,
          resetAt,
          quotaWaitSince,
        },
      },
    };
    if (options?.recover === true) {
      const taskId = run.delegatedTaskId!;
      const receipts = yield* CommandReceiptStoreV2;
      const dispatchStale = yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: quotaWaitNoticeCommandId(hold.payload.id),
        threadId: parentThreadId,
        messageId: MessageId.make(`message:delegated-task-quota-recovery:${hold.payload.id}`),
        text: "The wait was interrupted by restart.",
        notification: {
          source: { kind: "delegated_task", taskIds: [taskId], childThreadId },
          outcome: "updated",
          summary: "The wait was interrupted by restart.",
        },
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
      assert.isEmpty(dispatchStale.storedEvents);
      assert.isTrue(
        Option.isNone(yield* receipts.getByCommandId(quotaWaitNoticeCommandId(hold.payload.id))),
      );

      yield* eventSink.write({ events: [hold] });
      yield* (yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService).reconcile("startup");
      const childAfterRestart = yield* orchestrator.getThreadProjection(childThreadId);
      const recovered = childAfterRestart.turnItems.find((item) => item.id === hold.payload.id);
      assert.isTrue(
        recovered?.type === "system_notice" &&
          recovered.status === "cancelled" &&
          recovered.keepWarm?.interruptedByRestart === true,
      );
      const parentAfterRestart = yield* orchestrator.getThreadProjection(parentThreadId);
      const task = parentAfterRestart.subagents.find((candidate) => candidate.id === taskId)!;
      yield* eventSink.write({
        events: [
          {
            id: EventId.make(`event:${fixture}:terminal-task`),
            type: "subagent.updated",
            threadId: parentThreadId,
            occurredAt: now,
            payload: { ...task, status: "interrupted", completedAt: now },
          },
        ],
      });
      const afterSequence = yield* eventSink.latestSequence();
      const activation = yield* Deferred.make<void>();
      yield* reactor
        .start()
        .pipe(Effect.provideService(ServerActivation, Deferred.await(activation)));
      yield* Deferred.succeed(activation, undefined);
      const notified = yield* eventSink
        .stream({ afterSequence, eventType: "message.updated" })
        .pipe(
          Stream.filter(
            ({ event }) =>
              event.type === "message.updated" &&
              event.threadId === parentThreadId &&
              event.payload.id === `message:delegated-task-quota-recovery:${hold.payload.id}`,
          ),
          Stream.runHead,
        );
      assert.isTrue(Option.isSome(notified));
      yield* reactor.handle({ ...hold, payload: recovered! });
      const wakes = heldWakes(yield* orchestrator.getThreadProjection(parentThreadId), taskId);
      assert.lengthOf(
        wakes.filter((wake) => wake.id.startsWith("message:delegated-task-quota-recovery:")),
        1,
      );
      assert.isTrue(
        Option.isSome(yield* receipts.getByCommandId(quotaWaitNoticeCommandId(hold.payload.id))),
      );
      return;
    }

    const stale = {
      ...hold,
      id: EventId.make(`event:${fixture}:stale`),
      payload: {
        ...hold.payload,
        id: TurnItemId.make(`item:${fixture}:stale`),
        keepWarm: {
          ...hold.payload.keepWarm,
          quotaWaitSince: DateTime.formatIso(DateTime.subtract(now, { seconds: 1 })),
        },
      },
    };
    yield* eventSink.write({ events: [stale] });
    yield* reactor.handle(stale);
    assert.lengthOf(
      heldWakes(yield* orchestrator.getThreadProjection(parentThreadId), run.delegatedTaskId!),
      0,
    );
    yield* eventSink.write({
      events: [
        {
          ...stale,
          id: EventId.make(`event:${fixture}:stale-cleared`),
          payload: { ...stale.payload, status: "completed", completedAt: now },
        },
        hold,
      ],
    });
    yield* reactor.handle(hold);
    yield* reactor.handle({
      ...hold,
      payload: { ...hold.payload, keepWarm: { ...hold.payload.keepWarm, releaseAt: resetAt } },
    });
    const parent = yield* orchestrator.getThreadProjection(parentThreadId);
    const wakes = heldWakes(parent, run.delegatedTaskId!);
    assert.lengthOf(wakes, 1);
    const [wake] = wakes;
    assert.include(wake!.text, "protect its usage reserve");
    assert.include(wake!.text, resetAt);
    const firstWakeRun = parent.runs.find((row) => row.userMessageId === wake!.id)!;
    assert.equal(firstWakeRun.status, "queued");

    const reopened = {
      ...hold,
      id: EventId.make(`event:${fixture}:reopened`),
      payload: {
        ...hold.payload,
        id: TurnItemId.make(`item:${fixture}:reopened`),
        keepWarm: {
          kind: "pin" as const,
          reason: "short_cap" as const,
          releaseAt,
          resetAt,
          quotaWaitSince,
        },
      },
    };
    yield* eventSink.write({
      events: [
        {
          ...hold,
          id: EventId.make(`event:${fixture}:cleared`),
          payload: { ...hold.payload, status: "completed", completedAt: now },
        },
        reopened,
      ],
    });
    yield* reactor.handle(reopened);
    yield* reactor.handle({
      ...reopened,
      payload: {
        ...reopened.payload,
        keepWarm: { ...reopened.payload.keepWarm, releaseAt: resetAt },
      },
    });
    const parentAfterReopen = yield* orchestrator.getThreadProjection(parentThreadId);
    const wakesAfterReopen = heldWakes(parentAfterReopen, run.delegatedTaskId!);
    assert.lengthOf(wakesAfterReopen, 2);
    const reopenedWake = wakesAfterReopen.find((row) => row.id !== wake!.id)!;
    assert.include(reopenedWake.text, "short-session cap");
    const reopenedWakeRun = parentAfterReopen.runs.find(
      (row) => row.userMessageId === reopenedWake.id,
    )!;
    assert.equal(reopenedWakeRun.status, "queued");

    const endedSequence = yield* eventSink.latestSequence();
    const ownerRun = parent.runs.find((row) => row.status === "running")!;
    yield* eventSink.write({
      events: [
        {
          id: EventId.make(`event:${fixture}:owner-ended`),
          type: "run.updated",
          threadId: parentThreadId,
          runId: ownerRun.id,
          occurredAt: now,
          payload: { ...ownerRun, status: "completed", completedAt: now },
        },
      ],
    });
    const firstWakeOutcome = yield* eventSink
      .stream({
        afterSequence: endedSequence,
        eventType: "run.updated",
      })
      .pipe(
        Stream.filter(
          (stored) =>
            stored.event.type === "run.updated" && stored.event.payload.id === firstWakeRun.id,
        ),
        Stream.runHead,
      );
    const firstWakeEvent = Option.getOrThrow(firstWakeOutcome).event;
    assert.isTrue(
      firstWakeEvent.type === "run.updated" && firstWakeEvent.payload.status === "cancelled",
    );
  }).pipe(
    Effect.provide([
      DelegatedTaskHoldReactor.layer.pipe(Layer.provide(ProjectionStore.layer)),
      commandReceiptLayer,
    ]),
  );

export const verifySettledFollowUpSaysUnread = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const { parentThreadId, childThreadId, active, taskId } = yield* holdClientFollowUp(
      seed,
      "settled-client-followup",
      { parentBusy: false },
    );
    const endedSequence = yield* eventSink.latestSequence();
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event:settled-client-followup-active-ended"),
          type: "run.updated",
          threadId: childThreadId,
          runId: active.id,
          occurredAt: now,
          payload: { ...active, status: "interrupted", startedAt: now, completedAt: now },
        },
      ],
    });
    const activeTask = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === active.delegatedTaskId,
    )!;
    if (activeTask.result === null) {
      yield* waitForTask(endedSequence, active.delegatedTaskId!, "interrupted");
    }
    const settleSequence = yield* eventSink.latestSequence();
    yield* orchestrator.dispatch({
      type: "thread.settle",
      threadId: childThreadId,
      commandId: CommandId.make("command:settled-client-followup:settle"),
    });
    yield* waitForTask(settleSequence, taskId, "cancelled");
    const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === taskId,
    )!;
    assert.equal(
      task.result,
      "The child never read this message: it was cancelled before its run started, while held in the child's queue, when the child's thread settled. Send it again if it is still needed.",
    );
  });
