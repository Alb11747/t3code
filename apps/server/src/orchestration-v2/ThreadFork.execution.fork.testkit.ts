import { assert } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

/**
 * Forks a settled source whose native fork fails `forkFailures` times: as a thread fork, or as
 * a task a caller outside the source's turns starts under it (`subagent`).
 */
export const runForkWithFailingNativeSource = (
  forkFailures: number,
  subagent = false,
  replaceSource = false,
) => {
  const driver = ProviderDriverKind.make("claudeAgent");
  const instanceId = ProviderInstanceId.make("claudeAgent");
  const modelSelection = { instanceId, model: "test-model" };
  const started = Deferred.makeUnsafe<ProviderAdapter.ProviderAdapterTurnInput>();
  let forkCalls = 0;
  let startCalls = 0;
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (input) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        return {
          instanceId,
          driver,
          providerSessionId: input.providerSessionId,
          providerSession: {
            id: input.providerSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "ready",
            cwd: "/tmp/fork-missing-native-source",
            model: modelSelection.model,
            capabilities: ClaudeProviderCapabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.never,
          ensureThread: ({ threadId, existingProviderThread }) =>
            Effect.succeed({
              ...existingProviderThread!,
              appThreadId: threadId,
              nativeThreadRef: { driver, nativeId: "native-fresh-fork", strength: "strong" },
              status: "idle",
              updatedAt: now,
            }),
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          startTurn: (turn) =>
            Effect.sync(() => startCalls++).pipe(
              Effect.andThen(Deferred.succeed(started, turn)),
              Effect.asVoid,
            ),
          steerTurn: () => Effect.void,
          interruptTurn: () => Effect.void,
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: ({ sourceProviderThread, targetThreadId }) =>
            ++forkCalls <= forkFailures
              ? Effect.fail(
                  new ProviderAdapter.ProviderAdapterForkThreadError({
                    driver,
                    providerThreadId: sourceProviderThread.id,
                    cause:
                      "Session not found: native-deleted-source; authorization=BearerSyntheticSecret",
                  }),
                )
              : Effect.succeed({
                  ...sourceProviderThread,
                  appThreadId: targetThreadId,
                  nativeThreadRef: { driver, nativeId: "native-forked", strength: "strong" },
                  updatedAt: now,
                }),
        } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
      }),
  };
  return Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const now = yield* DateTime.now;
    const sourceThreadId = ThreadId.make("fork-missing-source");
    const targetThreadId = ThreadId.make("fork-missing-target");
    const providerThreadId = ProviderThreadId.make("fork-missing-native-thread");
    const sourceRunId = RunId.make("fork-missing-source-run");
    const rootNodeId = NodeId.make("fork-missing-source-root");
    const userMessageId = MessageId.make("fork-missing-source-message");

    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("fork-missing-create-source"),
      threadId: sourceThreadId,
      projectId: ProjectId.make("fork-missing-project"),
      title: "Fork missing source",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("fork-missing-provider-thread"),
          type: "provider-thread.updated",
          threadId: sourceThreadId,
          occurredAt: now,
          payload: {
            id: providerThreadId,
            driver,
            providerInstanceId: instanceId,
            providerSessionId: null,
            appThreadId: sourceThreadId,
            ownerNodeId: null,
            nativeThreadRef: { driver, nativeId: "native-deleted-source", strength: "strong" },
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
          id: EventId.make("fork-missing-source-run"),
          type: "run.created",
          threadId: sourceThreadId,
          runId: sourceRunId,
          occurredAt: now,
          payload: {
            id: sourceRunId,
            threadId: sourceThreadId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection,
            providerThreadId,
            userMessageId,
            rootNodeId,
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
        {
          id: EventId.make("fork-missing-source-root"),
          type: "node.updated",
          threadId: sourceThreadId,
          runId: sourceRunId,
          nodeId: rootNodeId,
          occurredAt: now,
          payload: {
            id: rootNodeId,
            threadId: sourceThreadId,
            runId: sourceRunId,
            parentNodeId: null,
            rootNodeId,
            kind: "root_turn",
            status: "completed",
            countsForRun: true,
            providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: now,
          },
        },
        {
          id: EventId.make("fork-missing-user-item"),
          type: "turn-item.updated",
          threadId: sourceThreadId,
          runId: sourceRunId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make("fork-missing-user-item"),
            threadId: sourceThreadId,
            runId: sourceRunId,
            nodeId: null,
            providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "user_message",
            createdBy: "user",
            creationSource: "web",
            inputIntent: "turn_start",
            messageId: userMessageId,
            text: "FORKED_SOURCE_MARKER",
            attachments: [],
          },
        },
      ],
    });
    let childThreadId = targetThreadId;
    if (subagent) {
      const forkSource = yield* orchestrator.getDelegatedForkSource(sourceThreadId);
      assert.deepEqual(forkSource, {
        runId: sourceRunId,
        modelSelection,
        nativeSession: "native-deleted-source",
      });
      const delegate = (commandId: string, outsideParentTurn: boolean) =>
        orchestrator.dispatch({
          type: "delegated_task.request",
          commandId: CommandId.make(commandId),
          parentThreadId: sourceThreadId,
          parentRunId: sourceRunId,
          parentNodeId: rootNodeId,
          task: "Continue the fork",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          completionWake: "always",
          context: "fork",
          forkSource: { runId: sourceRunId, nativeSession: "native-deleted-source" },
          ...(outsideParentTurn ? { outsideParentTurn } : {}),
          createdBy: "agent",
          creationSource: "mcp",
        });
      const setParentMode = (runtimeMode: "auto" | "full-access") =>
        orchestrator.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make(`fork-missing-mode-${runtimeMode}`),
          threadId: sourceThreadId,
          runtimeMode,
        });
      // A parent narrowed after the caller read it never gets a child above its modes.
      yield* setParentMode("auto");
      const narrowed = yield* delegate("fork-missing-narrowed", true).pipe(Effect.flip);
      assert.include(String((narrowed as { readonly cause?: unknown }).cause), "now runs in auto");
      yield* setParentMode("full-access");
      // Only a start from outside the parent's turns may join its settled run.
      const refused = yield* delegate("fork-missing-inside", false).pipe(Effect.flip);
      assert.include(String((refused as { readonly cause?: unknown }).cause), "is not active");
      yield* delegate("fork-missing-delegate", true);
      const source = yield* orchestrator.getThreadProjection(sourceThreadId);
      assert.deepEqual(
        source.runs.map((run) => run.id),
        [sourceRunId],
      );
      childThreadId = source.subagents[0]!.childThreadId!;
      if (replaceSource) {
        const sourceProviderThread = source.providerThreads.find(
          (thread) => thread.id === providerThreadId,
        )!;
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("fork-replace-source-session"),
              type: "provider-thread.updated",
              threadId: sourceThreadId,
              occurredAt: now,
              payload: {
                ...sourceProviderThread,
                nativeThreadRef: { driver, nativeId: "native-replacement", strength: "strong" },
              },
            },
          ],
        });
      }
    } else {
      yield* orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("fork-missing-fork"),
        sourceThreadId,
        targetThreadId,
        sourcePoint: { type: "run", runId: sourceRunId },
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("fork-missing-continue"),
        threadId: targetThreadId,
        messageId: MessageId.make("fork-missing-continue"),
        text: "Continue the fork",
        attachments: [],
        modelSelection,
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
    }
    // Run every start attempt so the last one runs with willRetry false.
    for (let attempt = 0; attempt < 5; attempt++) {
      yield* worker.drain();
      yield* TestClock.adjust("1 second");
    }

    const projection = yield* orchestrator.getThreadProjection(childThreadId);
    // A start that fails never reaches the provider, so there is no turn to wait for.
    const turn =
      subagent && (forkFailures > 0 || replaceSource) ? undefined : yield* Deferred.await(started);
    return { projection, turn, forkCalls, startCalls };
  }).pipe(
    Effect.provide(
      ProviderReplayHarness.layerWithRegistry(
        { name: "fork-missing-native-source" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        { runEffectWorker: false, runContinuationWorker: false },
      ),
    ),
  );
};

export const expectRunning = (projection: OrchestrationV2ThreadProjection) => {
  assert.deepEqual(
    projection.turnItems.flatMap((item) => (item.type === "error" ? [item.title] : [])),
    [],
  );
  assert.equal(projection.runs[0]?.status, "running");
};
