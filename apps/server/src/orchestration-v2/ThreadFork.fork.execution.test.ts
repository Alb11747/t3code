import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  runForkWithFailingNativeSource,
  expectRunning,
} from "./ThreadFork.execution.fork.testkit.ts";

it.effect.each([
  { execution: "portable_context", rejected: true },
  { execution: "native_fork", rejected: false },
] as const)(
  "a $execution fork's first /compact is rejected only when no history reaches it: $rejected",
  ({ execution, rejected }) => {
    const opened: Array<ProviderInstanceId> = [];
    const adapter = (driverName: "claudeAgent" | "codex") => {
      const driver = ProviderDriverKind.make(driverName);
      const instanceId = ProviderInstanceId.make(driverName);
      return {
        instanceId,
        driver,
        getCapabilities: () =>
          Effect.succeed(
            driver === "codex" ? CodexProviderCapabilities : ClaudeProviderCapabilities,
          ),
        planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
        openSession: (input) =>
          Effect.sync(() => opened.push(instanceId)).pipe(
            Effect.andThen(
              new ProviderAdapter.ProviderAdapterOpenSessionError({
                driver,
                providerSessionId: input.providerSessionId,
              }),
            ),
          ),
      } satisfies ProviderAdapter.ProviderAdapter["Service"];
    };
    const claude = adapter("claudeAgent");
    const target = execution === "portable_context" ? adapter("codex") : claude;
    return Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const now = yield* DateTime.now;
      const sourceThreadId = ThreadId.make("fork-compact-source");
      const targetThreadId = ThreadId.make("fork-compact-target");
      const providerThreadId = ProviderThreadId.make("fork-compact-native-thread");
      const sourceRunId = RunId.make("fork-compact-source-run");
      const userMessageId = MessageId.make("fork-compact-source-message");
      const sourceSelection = { instanceId: claude.instanceId, model: "test-model" };

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("fork-compact-create-source"),
        threadId: sourceThreadId,
        projectId: ProjectId.make("fork-compact-project"),
        title: "Fork compact source",
        modelSelection: sourceSelection,
        routerCoordinator: true,
        lead: true,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const item = {
        threadId: sourceThreadId,
        runId: sourceRunId,
        nodeId: null,
        providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        status: "completed",
        title: null,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
      } as const;
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("fork-compact-provider-thread"),
            type: "provider-thread.updated",
            threadId: sourceThreadId,
            occurredAt: now,
            payload: {
              id: providerThreadId,
              driver: claude.driver,
              providerInstanceId: claude.instanceId,
              providerSessionId: null,
              appThreadId: sourceThreadId,
              ownerNodeId: null,
              nativeThreadRef: {
                driver: claude.driver,
                nativeId: "native-fork-compact-source",
                strength: "strong",
              },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: 1,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            },
          },
          {
            id: EventId.make("fork-compact-source-run"),
            type: "run.created",
            threadId: sourceThreadId,
            runId: sourceRunId,
            occurredAt: now,
            payload: {
              id: sourceRunId,
              threadId: sourceThreadId,
              ordinal: 1,
              providerInstanceId: claude.instanceId,
              modelSelection: sourceSelection,
              providerThreadId,
              userMessageId,
              rootNodeId: null,
              activeAttemptId: null,
              status: "completed",
              queuePosition: null,
              requestedAt: now,
              startedAt: now,
              completedAt: now,
              checkpointId: null,
              contextHandoffId: null,
            },
          },
          // Each message alone exceeds the default 64k-byte handoff budget, so a
          // portable handoff omits both whole items.
          {
            id: EventId.make("fork-compact-user-item"),
            type: "turn-item.updated",
            threadId: sourceThreadId,
            runId: sourceRunId,
            occurredAt: now,
            payload: {
              ...item,
              id: TurnItemId.make("fork-compact-user-item"),
              ordinal: 1,
              type: "user_message",
              createdBy: "user",
              creationSource: "web",
              inputIntent: "turn_start",
              messageId: userMessageId,
              text: "u".repeat(65_000),
              attachments: [],
            },
          },
          {
            id: EventId.make("fork-compact-assistant-item"),
            type: "turn-item.updated",
            threadId: sourceThreadId,
            runId: sourceRunId,
            occurredAt: now,
            payload: {
              ...item,
              id: TurnItemId.make("fork-compact-assistant-item"),
              ordinal: 2,
              type: "assistant_message",
              messageId: MessageId.make("fork-compact-assistant-message"),
              text: "a".repeat(65_000),
              streaming: false,
            },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("fork-compact-fork"),
        sourceThreadId,
        targetThreadId,
        sourcePoint: { type: "run", runId: sourceRunId },
        createdBy: "user",
        creationSource: "web",
      });

      assert.isTrue((yield* orchestrator.getThreadShell(sourceThreadId))?.routerCoordinator);
      assert.isFalse((yield* orchestrator.getThreadShell(targetThreadId))?.routerCoordinator);
      assert.isTrue((yield* orchestrator.getThreadShell(sourceThreadId))?.lead);
      assert.isUndefined((yield* orchestrator.getThreadShell(targetThreadId))?.lead);
      yield* orchestrator.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("fork-compact-clear-coordinator"),
        threadId: sourceThreadId,
        routerCoordinator: false,
      });
      assert.isFalse((yield* orchestrator.getThreadShell(sourceThreadId))?.routerCoordinator);

      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("fork-compact-compact"),
        threadId: targetThreadId,
        messageId: MessageId.make("fork-compact-compact"),
        text: "/compact",
        attachments: [],
        modelSelection: { instanceId: target.instanceId, model: "test-model" },
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain();

      const projection = yield* orchestrator.getThreadProjection(targetThreadId);
      if (execution === "portable_context") {
        assert.equal(projection.contextTransfers[0]?.resolution?.strategy, "portable_context");
        assert.deepEqual(projection.contextHandoffs[0]?.history?.messages, []);
      } else {
        assert.isEmpty(projection.contextHandoffs);
      }
      const emptyCompaction = projection.turnItems.some(
        (turnItem) =>
          turnItem.type === "error" &&
          turnItem.failure.message === "Start a conversation before compacting this thread.",
      );
      assert.equal(emptyCompaction, rejected);
      assert.deepEqual(opened, rejected ? [] : [target.instanceId]);
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry(
          { name: `fork-compact-${execution}` },
          ProviderAdapterRegistry.layerFromAdapters(
            target === claude ? [claude] : [claude, target],
          ),
          // The explicit drain owns execution; a daemon could claim the effect first.
          { runEffectWorker: false },
        ),
      ),
    );
  },
);

it.effect("a native fork that fails before its last attempt still forks natively", () =>
  Effect.gen(function* () {
    const { projection, forkCalls } = yield* runForkWithFailingNativeSource(1);
    expectRunning(projection);
    assert.equal(forkCalls, 2);
    assert.equal(projection.contextTransfers[0]?.status, "consumed");
    assert.equal(projection.contextTransfers[0]?.resolution?.strategy, "native_fork");
  }),
);

it.effect(
  "a task started outside its parent's turns forks the parent's conversation natively",
  () =>
    Effect.gen(function* () {
      const { projection, turn, forkCalls } = yield* runForkWithFailingNativeSource(0, true);
      expectRunning(projection);
      assert.equal(projection.thread.lineage.relationshipToParent, "subagent");
      assert.equal(forkCalls, 1);
      const fork = projection.contextTransfers.find((transfer) => transfer.type === "fork");
      assert.equal(fork?.status, "consumed");
      assert.equal(fork?.resolution?.strategy, "native_fork");
      assert.equal(fork?.sourcePoint.runId, RunId.make("fork-missing-source-run"));
      assert.include(JSON.stringify(turn), "Continue the fork");
    }),
);

it.effect("a forked task whose native fork fails fails instead of starting from a summary", () =>
  Effect.gen(function* () {
    const { projection, startCalls } = yield* runForkWithFailingNativeSource(
      Number.POSITIVE_INFINITY,
      true,
    );
    assert.equal(projection.runs[0]?.status, "failed");
    assert.equal(startCalls, 0);
    assert.deepEqual(projection.contextHandoffs, []);
    assert.notEqual(
      projection.contextTransfers.find((transfer) => transfer.type === "fork")?.status,
      "resolved_portable",
    );
  }),
);

it.effect("fails a delegated fork visibly when its native source changes after creation", () =>
  Effect.gen(function* () {
    const { projection, forkCalls, startCalls } = yield* runForkWithFailingNativeSource(
      0,
      true,
      true,
    );
    assert.equal(projection.runs[0]?.status, "failed");
    assert.equal(forkCalls, 0);
    assert.equal(startCalls, 0);
    const error = projection.turnItems.find(
      (item) => item.type === "error" && item.title === "Fork source changed",
    );
    assert.equal(
      error?.type === "error" ? error.failure.message : undefined,
      "The parent's native session changed after the fork was created. Start a new fork with a fresh request ID.",
    );
  }),
);
