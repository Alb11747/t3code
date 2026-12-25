import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as TestClock from "effect/testing/TestClock";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  EventId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ServerSettings from "../serverSettings.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EventSink from "./EventSink.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import { layerTest, createWatchingThread, send, delegate } from "./ThreadStop.fork.testkit.ts";
import { runEvent, driver, modelSelection } from "./DelegatedCompletionDelivery.fork.testkit.ts";
import { restartContinuationRun, continueRestartedRun } from "./RestartContinuation.ts";

const settings = ServerSettings.layerTest({ continueThreadsAfterServerUpdate: true });
const layer = ProviderRuntimeRecovery.layer.pipe(
  Layer.provide(IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom))),
  Layer.provide(settings),
  Layer.provideMerge(layerTest),
);

const recover = Effect.fn("recoverContinuation")(function* (
  status: "running" | "waiting" | "completed" | "before-start",
  gapMinutes?: number,
) {
  const threadId = ThreadId.make("restart");
  const runId = RunId.make("restart");
  const source = RunId.make("previous");
  const now = yield* DateTime.now;
  const nowMs = DateTime.toEpochMillis(now);
  const commandId = CommandId.make("seed");
  const providerThreadId = ProviderThreadId.make("restart");
  const providerSessionId = ProviderSessionId.make("restart");
  const attemptId = RunAttemptId.make("restart");
  const nodeId = NodeId.make("restart");
  const providerInstanceId = modelSelection.instanceId;
  const sink = yield* EventSink.EventSinkV2;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* createWatchingThread(threadId, 1);
  const beforeStart = status === "before-start";
  const settled = status === "waiting" || status === "completed";
  const run = runEvent({
    threadId,
    runId,
    providerThreadId,
    ordinal: 2,
    status: beforeStart ? "running" : status,
    now,
  });
  const events: OrchestrationV2DomainEvent[] = [
    {
      id: EventId.make("session"),
      type: "provider-session.attached",
      threadId,
      occurredAt: now,
      payload: {
        id: providerSessionId,
        driver,
        providerInstanceId,
        status: "ready",
        cwd: "/repo",
        model: modelSelection.model,
        capabilities: CodexProviderCapabilities,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      },
    },
    {
      id: EventId.make("provider"),
      type: "provider-thread.updated",
      threadId,
      occurredAt: now,
      payload: {
        id: providerThreadId,
        appThreadId: threadId,
        ownerNodeId: null,
        providerSessionId,
        providerInstanceId,
        driver,
        nativeThreadRef: { driver, nativeId: "native", strength: "strong" },
        nativeConversationHeadRef: null,
        status: "active",
        firstRunOrdinal: 1,
        lastRunOrdinal: 2,
        forkedFrom: null,
        handoffIds: [],
        createdAt: now,
        updatedAt: now,
        pendingBackgroundTasks: settled
          ? [{ kind: "background_task", taskId: "awaited", description: "Check build" }]
          : [],
      },
    },
    {
      ...run,
      payload: {
        ...run.payload,
        rootNodeId: nodeId,
        activeAttemptId: attemptId,
        restartContinuationOfRunId: source,
        requestedAt: DateTime.subtract(now, { minutes: 22 }),
      },
    },
  ];
  if (!beforeStart)
    events.push(
      {
        id: EventId.make("attempt"),
        type: "run-attempt.updated",
        threadId,
        runId,
        occurredAt: now,
        payload: {
          id: attemptId,
          runId,
          attemptOrdinal: 1,
          rootNodeId: nodeId,
          providerInstanceId,
          providerThreadId,
          providerTurnId: ProviderTurnId.make("restart"),
          reason: "initial",
          status: settled ? "completed" : "running",
          startedAt: now,
          completedAt: settled ? now : null,
        },
      },
      {
        id: EventId.make("turn"),
        type: "provider-turn.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: ProviderTurnId.make("restart"),
          providerThreadId,
          nodeId,
          runAttemptId: attemptId,
          nativeTurnRef: null,
          ordinal: 2,
          status: settled ? "completed" : "running",
          startedAt: now,
          completedAt: settled ? now : null,
        },
      },
    );
  yield* sink.writeWithEffects({
    commandId,
    events,
    effects: beforeStart
      ? []
      : [
          {
            id: `effect:restart-continuation:${source}`,
            commandId,
            threadId,
            request: {
              type: "provider-runtime.continue",
              sourceRunId: source,
              processLossCount: 3,
              ...(gapMinutes === undefined
                ? {}
                : { lastProcessLossAtMs: nowMs - gapMinutes * 60000 }),
            },
          },
        ],
  });
  if (beforeStart) {
    const projection = yield* orchestrator.getThreadProjection(threadId);
    assert.equal(
      restartContinuationRun(
        {
          ...projection,
          runs: projection.runs.map((r) => ({ ...r, status: "starting" })),
          providerThreads: projection.providerThreads.map((t) => ({ ...t, status: "idle" })),
          providerSessions: projection.providerSessions.map((s) => ({ ...s, status: "stopped" })),
        },
        now,
      )?.id,
      runId,
    );
  }
  yield* (yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService).recover;
  const record = yield* (yield* EffectOutbox.EffectOutboxV2).get(
    `effect:restart-continuation:${runId}`,
  );
  return { request: Option.getOrUndefined(record)?.request, runId, nowMs };
});

it.effect("recovers an admitted continuation after another crash before provider start", () =>
  Effect.gen(function* () {
    const { request, runId, nowMs } = yield* recover("before-start");
    assert.deepEqual(request, {
      type: "provider-runtime.continue",
      sourceRunId: runId,
      processLossCount: 1,
      lastProcessLossAtMs: nowMs,
    });
  }).pipe(Effect.provide(layer)),
);

it.effect.each([
  { status: "running", gapMinutes: 1, count: 4 },
  { status: "running", gapMinutes: 22, count: 1 },
  { status: "running", gapMinutes: undefined, count: 1 },
  { status: "completed", gapMinutes: 1, count: 1 },
  { status: "waiting", gapMinutes: 1, count: 1 },
] as const)(
  "persists count $count for $status work after a $gapMinutes minute gap",
  ({ status, gapMinutes, count }) =>
    Effect.gen(function* () {
      const { request, runId, nowMs } = yield* recover(status, gapMinutes);
      assert.deepEqual(request, {
        type: "provider-runtime.continue",
        sourceRunId: runId,
        processLossCount: count,
        lastProcessLossAtMs: nowMs,
      });
    }).pipe(Effect.provide(layer)),
);
it.effect.each([
  {
    scenario: "blocks the running task",
    taskStatus: "running",
    stopStatus: "completed",
    preservesDelegates: false,
    expected: 0,
  },
  {
    scenario: "does not block work after the task settles",
    taskStatus: "completed",
    stopStatus: "completed",
    preservesDelegates: false,
    expected: 1,
  },
  {
    scenario: "does not block the running task after a cancelled Stop",
    taskStatus: "running",
    stopStatus: "cancelled",
    preservesDelegates: false,
    expected: 1,
  },
  {
    scenario: "does not block the running task when Stop preserves delegates",
    taskStatus: "running",
    stopStatus: "completed",
    preservesDelegates: true,
    expected: 1,
  },
] as const)(
  "a parent's Stop on the task's run $scenario",
  ({ taskStatus, stopStatus, preservesDelegates, expected }) =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const parentThreadId = ThreadId.make("parent");
      yield* createWatchingThread(parentThreadId, 2);
      yield* send(parentThreadId, "start", "start_immediately");
      const threadId = yield* delegate(parentThreadId, "review");
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const parent = yield* orchestrator.getThreadProjection(parentThreadId);
      const child = yield* orchestrator.getThreadProjection(threadId);
      const task = parent.subagents[0]!;
      const source = child.runs[0]!;
      const sink = yield* EventSink.EventSinkV2;
      yield* sink.write({
        events: [
          {
            id: EventId.make("parent-task"),
            type: "subagent.updated",
            threadId: parentThreadId,
            occurredAt: now,
            payload: {
              ...task,
              status: taskStatus,
              result: taskStatus === "completed" ? "Done." : null,
            },
          },
          {
            id: EventId.make("stop"),
            type: "turn-item.updated",
            threadId: parentThreadId,
            occurredAt: now,
            payload: {
              id: TurnItemId.make("stop"),
              threadId: parentThreadId,
              runId: task.runId,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 100,
              status: stopStatus,
              title: null,
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              type: "run_interrupt_request",
              message: "Stop",
              ...(preservesDelegates ? { preserveDelegatedTasks: true } : {}),
            },
          },
        ],
      });
      // Startup reconcile cancels the cut-short run under its own command, which the run-update
      // reaction skips; a plain write would settle the task as unread before the restart check.
      yield* sink.write({
        commandId: CommandId.make(`command:runtime-reconcile:startup:${threadId}`),
        events: [
          {
            id: EventId.make("child"),
            type: "run.updated",
            threadId,
            runId: source.id,
            occurredAt: now,
            payload: { ...source, status: "cancelled", completedAt: now },
          },
          {
            id: EventId.make("turn"),
            type: "provider-turn.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: ProviderTurnId.make("child"),
              providerThreadId: source.providerThreadId ?? ProviderThreadId.make("child"),
              nodeId: source.rootNodeId!,
              runAttemptId: source.activeAttemptId,
              nativeTurnRef: null,
              ordinal: 1,
              status: "cancelled",
              startedAt: now,
              completedAt: now,
            },
          },
        ],
      });
      yield* continueRestartedRun({ threadId, sourceRunId: source.id }).pipe(
        Effect.provide(settings),
      );
      const resumed = yield* orchestrator.getThreadProjection(threadId);
      assert.lengthOf(
        resumed.runs.filter((r) => r.restartContinuationOfRunId === source.id),
        expected,
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["spaced", "capped", "queued"] as const)(
  "recovers a delegated start after process loss (%s)",
  (scenario) =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("restart-resend");
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
      yield* createWatchingThread(threadId, 1);
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        threadId,
        commandId: CommandId.make("send"),
        messageId: MessageId.make("resume"),
        text: "Resume this work after restart",
        attachments: [],
        createdBy: "agent",
        creationSource: "mcp",
        dispatchMode: { type: "start_immediately" },
      });
      const before = yield* orchestrator.getThreadProjection(threadId);
      const run = before.runs[0]!;
      const runId = run.id;
      const commandId = CommandId.make(`command:restart-resend:${runId}`);
      const now = yield* DateTime.now;
      const common = { threadId, runId, occurredAt: now };
      if (scenario === "queued") {
        const boundaryOffer = {
          id: "offer-before-restart",
          targetRunId: RunId.make("earlier"),
          providerTurnId: ProviderTurnId.make("earlier"),
        };
        yield* sink.write({
          events: [
            {
              ...common,
              id: EventId.make("offer"),
              type: "run.updated",
              payload: { ...run, status: "queued", queuePosition: 1, boundaryOffer },
            },
          ],
        });
        yield* recovery.reconcile("startup");
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(after.runs[0]?.status, "queued");
        assert.deepEqual(after.runs[0]?.boundaryOffer, boundaryOffer);
        assert.isNotTrue(after.runs[0]?.queueHeld);
        assert.isEmpty(yield* outbox.listByCommandId(commandId));
        return;
      }
      yield* sink.write({
        events: [
          {
            ...common,
            id: EventId.make("run"),
            type: "run.updated",
            payload: { ...run, status: "running", startedAt: now },
          },
          {
            ...common,
            id: EventId.make("attempt"),
            type: "run-attempt.updated",
            payload: { ...before.attempts[0]!, status: "running", startedAt: now },
          },
          {
            ...common,
            id: EventId.make("node"),
            type: "node.updated",
            payload: { ...before.nodes[0]!, status: "running", startedAt: now },
          },
        ],
      });
      // Only claimed resends count. Space them beyond the crash window in the control case.
      yield* outbox.reconcileAfterProcessLoss;
      const workerId = "prior-worker";
      for (let i = 0; i < 3; i++) {
        const id = "prior-" + i;
        yield* outbox.enqueue([
          { id, threadId, commandId, request: { type: "provider-turn.start", runId } },
        ]);
        const claimed = Option.getOrThrow(yield* outbox.claimNext({ workerId }));
        assert.equal(claimed.id, id);
        assert.isTrue(yield* outbox.fail({ workerId, effectId: id, error: "process lost" }));
        yield* TestClock.adjust(scenario === "spaced" ? "1 hour" : "1 second");
      }
      const summary = yield* recovery.reconcile("startup");
      const saved = yield* orchestrator.getThreadProjection(threadId);
      const attempts = yield* outbox.listByCommandId(commandId);
      if (scenario === "spaced") {
        assert.equal(summary.terminalizedRuns, 0);
        assert.equal(saved.runs[0]?.status, "starting");
        assert.isNull(saved.runs[0]?.startedAt);
        assert.equal(saved.attempts[0]?.status, "pending");
        assert.lengthOf(attempts, 4);
        assert.deepEqual(attempts.find((row) => row.status === "pending")?.request, {
          type: "provider-turn.start",
          runId,
        });
      } else {
        assert.equal(summary.terminalizedRuns, 1);
        assert.equal(saved.runs[0]?.status, "cancelled");
        assert.equal(saved.attempts[0]?.status, "cancelled");
        assert.equal(saved.nodes[0]?.status, "cancelled");
        assert.lengthOf(attempts, 3);
        assert.equal(
          saved.turnItems.find((item) => item.type === "system_notice")?.title,
          "Automatic continuation stopped after repeated restarts",
        );
      }
    }).pipe(Effect.provide(layer)),
);
it.effect.each(["waiting", "cancelled"] as const)(
  "wakes a %s run whose awaited monitor the restart cancelled, with the note as its prompt",
  (status) =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("restart-monitor");
      yield* createWatchingThread(threadId, 1);
      yield* send(threadId, "watch CI", "start_immediately");
      const engine = yield* Orchestrator.OrchestratorV2;
      const source = (yield* engine.getThreadProjection(threadId)).runs[0]!;
      const now = yield* DateTime.now;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("monitor-cancelled"),
            type: "run.updated",
            threadId,
            runId: source.id,
            occurredAt: now,
            payload: {
              ...source,
              status,
              completedAt: status === "cancelled" ? now : null,
              restartCancelledBackgroundWork: [
                { kind: "monitor", label: "Watch CI run 42", awaited: true },
                { kind: "shell", label: "vp run dev" },
              ],
            },
          },
        ],
      });
      yield* continueRestartedRun({ threadId, sourceRunId: source.id }).pipe(
        Effect.provide(settings),
      );
      const after = yield* engine.getThreadProjection(threadId);
      const resumed = after.runs.filter((run) => run.restartContinuationOfRunId === source.id);
      assert.lengthOf(resumed, 1);
      const prompt = after.messages.find((m) => m.id === resumed[0]?.userMessageId)?.text ?? "";
      assert.include(prompt, "- monitor: Watch CI run 42");
      assert.include(prompt, "- shell: vp run dev");
    }).pipe(Effect.provide(layerTest)),
);
