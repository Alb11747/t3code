import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ProviderCapabilities,
  OrchestrationV2ProviderThread,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import { accountMoveCompactionMessageId } from "../src/provider/ThreadAccountRouting.fork.ts";
import { ClaudeProviderCapabilities } from "../src/orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "../src/orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EventSink from "../src/orchestration-v2/EventSink.ts";
import * as Orchestrator from "../src/orchestration-v2/Orchestrator.ts";
import * as EffectWorker from "../src/orchestration-v2/EffectWorker.ts";
import * as ProviderAdapterRegistry from "../src/orchestration-v2/ProviderAdapterRegistry.ts";
import { CLAUDE_MODEL_SELECTION, CODEX_MODEL_SELECTION } from "./fixtures/shared.ts";
import * as ProviderReplayHarness from "./ProviderReplayHarness.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

const threadId = ThreadId.make("thread:provider-switch");
const projectId = ProjectId.make("project:provider-switch");
const CODEX_DRIVER = ProviderDriverKind.make("codex");
const CLAUDE_DRIVER = ProviderDriverKind.make("claudeAgent");
interface CapturedTurn {
  readonly driver: ProviderDriverKind;
  readonly text: string;
  readonly nativeThreadId: string | null;
  readonly idleCompaction?: true;
  readonly promptCacheExpiresAt?: DateTime.Utc;
}

function makeTestAdapter(input: {
  readonly driver: ProviderDriverKind;
  readonly capabilities: OrchestrationV2ProviderCapabilities;
  readonly modelSelection: ModelSelection;
  readonly capturedTurns: Ref.Ref<ReadonlyArray<CapturedTurn>>;
  readonly failSecondStart?: boolean;
  readonly expiresAt?: DateTime.Utc;
  readonly holdFirstTurn?: Deferred.Deferred<void>;
}): ProviderAdapter.ProviderAdapter["Service"] {
  const {
    driver,
    capabilities,
    modelSelection: { instanceId, model },
  } = input;
  let generation = 0;
  return {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: ({ providerSessionId, runtimePolicy }) =>
      Effect.gen(function* () {
        const events = yield* PubSub.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const now = yield* DateTime.now;
        const runtime: ProviderAdapter.ProviderAdapterSessionRuntime = {
          instanceId,
          driver,
          providerSessionId,
          providerSession: {
            id: providerSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "ready",
            cwd: runtimePolicy.cwd ?? process.cwd(),
            model,
            capabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.fromPubSub(events),
          ...(input.failSecondStart ? { getModelContextWindow: () => 1_000_000 } : {}),
          ensureThread: ({ threadId }) => {
            const nativeId = `${driver}:${threadId}:${generation++}`;
            return Effect.succeed({
              id: ProviderThreadId.make(`provider-thread:${nativeId}`),
              driver,
              providerInstanceId: instanceId,
              providerSessionId,
              appThreadId: threadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId, strength: "strong" },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            } satisfies OrchestrationV2ProviderThread);
          },
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          compactThread: (input) => runtime.startTurn(input),
          startTurn: ({
            message,
            providerThread,
            threadId,
            rootNodeId,
            runId,
            attemptId,
            runOrdinal,
            idleCompaction,
            promptCacheExpiresAt,
          }) =>
            Effect.gen(function* () {
              if (input.failSecondStart && runOrdinal === 2)
                return yield* new ProviderAdapter.ProviderAdapterProtocolError({
                  driver,
                  detail: "turn start failed before acceptance",
                });
              yield* Ref.update(input.capturedTurns, (turns) => [
                ...turns,
                {
                  driver,
                  text: message.text,
                  nativeThreadId: providerThread.nativeThreadRef?.nativeId ?? null,
                  ...(idleCompaction === undefined ? {} : { idleCompaction }),
                  ...(promptCacheExpiresAt === undefined ? {} : { promptCacheExpiresAt }),
                },
              ]);
              if (runOrdinal === 1 && input.holdFirstTurn) {
                yield* Deferred.succeed(input.holdFirstTurn, undefined);
                return;
              }
              const startedAt = yield* DateTime.now;
              const id = ProviderTurnId.make(`turn:${driver}:${threadId}:${runOrdinal}`);
              const turn = {
                id,
                providerThreadId: providerThread.id,
                nodeId: rootNodeId,
                runAttemptId: attemptId,
                nativeTurnRef: { driver, nativeId: id, strength: "strong" },
                ordinal: runOrdinal,
                startedAt,
              } as const;
              if (runOrdinal === 1 && input.expiresAt) {
                yield* PubSub.publish(events, {
                  type: "provider_turn.updated",
                  driver,
                  providerTurn: {
                    ...turn,
                    status: "running",
                    completedAt: null,
                    tokenUsage: {
                      usedTokens: 1000,
                      updatedAt: DateTime.formatIso(startedAt),
                      promptCacheExpiresAt: DateTime.formatIso(input.expiresAt),
                    },
                  },
                });
              }
              yield* PubSub.publishAll(events, [
                {
                  type: "provider_turn.updated",
                  driver,
                  providerTurn: { ...turn, status: "completed", completedAt: startedAt },
                },
                {
                  type: "turn_item.updated",
                  driver,
                  turnItem: {
                    id: TurnItemId.make("answer:" + id),
                    threadId,
                    runId,
                    nodeId: rootNodeId,
                    providerThreadId: providerThread.id,
                    providerTurnId: id,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: runOrdinal * 100 + 1,
                    status: "completed",
                    title: null,
                    startedAt,
                    completedAt: startedAt,
                    updatedAt: startedAt,
                    type: "assistant_message",
                    messageId: MessageId.make("answer:" + id),
                    text: "Ready",
                    streaming: false,
                  },
                },
                {
                  type: "turn.terminal",
                  driver,
                  providerThreadId: providerThread.id,
                  providerTurnId: id,
                  runOrdinal,
                  status: "completed",
                  failure: null,
                  threadDisposition: "reusable",
                },
              ]);
            }),
          steerTurn: () => Effect.die("unexpected steer"),
          interruptTurn: () => Effect.die("unexpected interrupt"),
          respondToRuntimeRequest: () => Effect.die("unexpected runtime request"),
          readThreadSnapshot: () => Effect.die("unexpected snapshot"),
          rollbackThread: () => Effect.die("unexpected rollback"),
          forkThread: () => Effect.die("unexpected fork"),
        };
        return runtime;
      }),
  };
}

const waitForIdle = Effect.fn("ProviderSwitchTest.waitForIdle")(function* (
  targetThreadId: ThreadId,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const isIdle = (projection: OrchestrationV2ThreadProjection) =>
    projection.runs.every(
      (run) => !["queued", "starting", "running", "waiting"].includes(run.status),
    );
  const afterSequence = yield* eventSink.latestSequence();
  const current = yield* orchestrator.getThreadProjection(targetThreadId);
  if (isIdle(current)) {
    return current;
  }
  // Projections commit with their events, so each later event is the only time to re-read.
  const [idle] = yield* eventSink.stream({ afterSequence }).pipe(
    Stream.mapEffect(() => orchestrator.getThreadProjection(targetThreadId)),
    Stream.filter(isIdle),
    Stream.take(1),
    Stream.runCollect,
  );
  if (idle === undefined) {
    return yield* Effect.die(
      new Error("Provider switch test event stream ended before the thread went idle"),
    );
  }
  return idle;
});

describe("orchestration v2 provider switching", () => {
  it.live.each(["idle", "account move", "manual"] as const)(
    "forwards the cache expiry only for warm compaction (%s)",
    (trigger) =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("compaction-cache-expiry");
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const expiresAt = DateTime.add(yield* DateTime.now, { minutes: 5 });
        const routingChecks: Array<{ cwd: string | null; messageId: MessageId }> = [];
        const registry = ProviderAdapterRegistry.layerFromAdapters([
          {
            ...makeTestAdapter({
              driver: CLAUDE_DRIVER,
              capabilities: ClaudeProviderCapabilities,
              modelSelection: CLAUDE_MODEL_SELECTION,
              capturedTurns,
              expiresAt,
            }),
            idleCompactionRouting: (input) =>
              Effect.sync(() => {
                routingChecks.push(input);
                return "direct" as const;
              }),
          },
        ]);
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cache-expiry:create"),
            threadId,
            projectId,
            createdBy: "user",
            creationSource: "web",
            title: "Compaction cache expiry",
            modelSelection: CLAUDE_MODEL_SELECTION,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cache-expiry:seed"),
            messageId: MessageId.make("cache-expiry:seed"),
            threadId,
            text: "Start the thread",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "start_immediately" },
          });
          assert.equal((yield* waitForIdle(threadId)).runs.at(-1)?.status, "completed");
          yield* worker.drain();

          const messageId =
            trigger === "account move"
              ? accountMoveCompactionMessageId(
                  threadId,
                  DateTime.toEpochMillis(yield* DateTime.now),
                )
              : MessageId.make("cache-expiry:compact");
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(messageId),
            messageId,
            threadId,
            text: "/compact",
            attachments: [],
            ...(trigger === "idle" ? { idleCompaction: "beforeCacheExpires" as const } : {}),
            ...(trigger === "manual"
              ? { createdBy: "user" as const, creationSource: "web" as const }
              : { createdBy: "agent" as const, creationSource: "server" as const }),
            dispatchMode: {
              type: trigger === "account move" ? "queue_after_active" : "start_immediately",
            },
          });
          const finished = yield* waitForIdle(threadId);
          assert.equal(
            finished.runs.at(-1)?.status,
            "completed",
            finished.turnItems.find((item) => item.type === "error")?.failure.message,
          );

          assert.deepEqual(routingChecks, trigger === "idle" ? [{ cwd, messageId }] : []);
          const turns = yield* Ref.get(capturedTurns);
          assert.lengthOf(turns, 2);
          assert.equal(turns[1]?.text, "/compact");
          assert.equal(turns[1]?.idleCompaction, trigger === "manual" ? undefined : true);
          assert.deepEqual(
            turns[1]?.promptCacheExpiresAt,
            trigger === "manual" ? undefined : expiresAt,
          );
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              {
                name: "compaction-cache-expiry",
                runtimePolicyOverride: {
                  cwd,
                  approvalPolicy: "never",
                  sandboxPolicy: { type: "readOnly" },
                },
              },
              registry,
            ),
          ),
        );
      }),
  );

  it.live("fails an unsupported queued handoff and advances to the next queued provider", () =>
    Effect.gen(function* () {
      const cwd = yield* checkpointWorkspace("queued-handoff-rejection");
      const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
      const started = yield* Deferred.make<void>();
      const rejectedThreadId = ThreadId.make("thread:queued-handoff-rejection");
      const rejectedMessageId = MessageId.make("message:queued-handoff-rejection:claude");
      const unsupportedClaudeCapabilities = {
        ...ClaudeProviderCapabilities,
        context: {
          ...ClaudeProviderCapabilities.context,
          canConsumeHandoffSummaries: false,
        },
      };
      const layerRegistry = ProviderAdapterRegistry.layerFromAdapters([
        makeTestAdapter({
          driver: CODEX_DRIVER,
          capabilities: CodexProviderCapabilities,
          modelSelection: CODEX_MODEL_SELECTION,
          capturedTurns,
          holdFirstTurn: started,
        }),
        makeTestAdapter({
          driver: CLAUDE_DRIVER,
          capabilities: unsupportedClaudeCapabilities,
          modelSelection: CLAUDE_MODEL_SELECTION,
          capturedTurns,
        }),
      ]);
      const projection = yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        yield* orchestrator.dispatch({
          type: "thread.create",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("command:queued-handoff-rejection:create"),
          threadId: rejectedThreadId,
          projectId: ProjectId.make("project:queued-handoff-rejection"),
          title: "Queued handoff rejection",
          modelSelection: CODEX_MODEL_SELECTION,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("command:queued-handoff-rejection:first"),
          threadId: rejectedThreadId,
          messageId: MessageId.make("message:queued-handoff-rejection:first"),
          text: "First Codex turn",
          attachments: [],
          modelSelection: CODEX_MODEL_SELECTION,
          dispatchMode: { type: "start_immediately" },
        });
        yield* Deferred.await(started);
        const active = yield* orchestrator.getThreadProjection(rejectedThreadId);
        const now = yield* DateTime.now;
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("event:queued-handoff-rejection:existing-item"),
              type: "turn-item.updated",
              threadId: rejectedThreadId,
              runId: active.runs[0]!.id,
              nodeId: active.runs[0]!.rootNodeId!,
              providerInstanceId: CODEX_MODEL_SELECTION.instanceId,
              occurredAt: now,
              payload: {
                id: TurnItemId.make("turn-item:queued-handoff-rejection:existing-item"),
                threadId: rejectedThreadId,
                runId: active.runs[0]!.id,
                nodeId: active.runs[0]!.rootNodeId!,
                providerThreadId: active.runs[0]!.providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 150,
                status: "completed",
                title: null,
                inputIntent: "turn_start",
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "user_message",
                messageId: rejectedMessageId,
                text: "Unsupported Claude turn",
                attachments: [],
                createdBy: "user",
                creationSource: "web",
              },
            },
          ],
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("command:queued-handoff-rejection:claude"),
          threadId: rejectedThreadId,
          messageId: rejectedMessageId,
          text: "Unsupported Claude turn",
          attachments: [],
          modelSelection: CLAUDE_MODEL_SELECTION,
          dispatchMode: { type: "queue_after_active" },
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("command:queued-handoff-rejection:later"),
          threadId: rejectedThreadId,
          messageId: MessageId.make("message:queued-handoff-rejection:later"),
          text: "Later Codex turn",
          attachments: [],
          modelSelection: CODEX_MODEL_SELECTION,
          dispatchMode: { type: "queue_after_active" },
        });
        const queued = yield* orchestrator.getThreadProjection(rejectedThreadId);
        assert.deepEqual(
          queued.runs.map((run) => run.status),
          ["running", "queued", "queued"],
        );
        const queuedItem = queued.turnItems.find(
          (item) => item.type === "user_message" && item.messageId === rejectedMessageId,
        );
        assert.equal(queuedItem?.runId, queued.runs[1]?.id);
        assert.equal(queuedItem?.providerThreadId, queued.runs[1]?.providerThreadId);
        assert.equal(queuedItem?.status, "pending");
        assert.isNull(queuedItem?.startedAt);
        assert.isNull(queuedItem?.completedAt);
        assert.isFalse(queued.visibleTurnItems.some((row) => row.item.id === queuedItem?.id));
        const queuedSequence = yield* eventSink.latestSequence({ threadId: rejectedThreadId });
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("event:queued-handoff-rejection:first-complete"),
              type: "run.updated",
              threadId: rejectedThreadId,
              runId: queued.runs[0]!.id,
              providerInstanceId: CODEX_MODEL_SELECTION.instanceId,
              occurredAt: now,
              payload: { ...queued.runs[0]!, status: "completed", completedAt: now },
            },
          ],
        });
        yield* orchestrator.resumeQueuedRuns;
        yield* orchestrator.streamStoredEvents.pipe(
          Stream.filter(
            (event) =>
              event.event.type === "run.updated" &&
              event.event.runId === queued.runs[2]?.id &&
              event.event.payload.status === "completed",
          ),
          Stream.runHead,
        );
        yield* worker.drain();
        // Clients whose bounded snapshot omitted the hidden queued item must
        // receive it while the run is still queued, before it fails.
        const throughSequence = yield* eventSink.latestSequence({ threadId: rejectedThreadId });
        const failureEvents = yield* eventSink
          .stream({ threadId: rejectedThreadId, afterSequence: queuedSequence })
          .pipe(
            Stream.takeUntil((stored) => stored.sequence === throughSequence),
            Stream.map(({ event }) => event),
            Stream.filter((event) => event.runId === queued.runs[1]!.id),
            Stream.runCollect,
          );
        const republished = failureEvents.findIndex(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "user_message" &&
            event.payload.messageId === rejectedMessageId,
        );
        assert.isAtLeast(republished, 0);
        const restored = failureEvents[republished];
        assert.equal(restored?.type, "turn-item.updated");
        if (restored?.type === "turn-item.updated") {
          assert.deepEqual(restored.payload, {
            ...queuedItem,
            // Fork: a reused message moves into its owning run when it leaves Pending.
            ordinal: queued.runs[1]!.ordinal * 1_000_000 + 1,
            status: "failed",
            completedAt: restored.occurredAt,
            updatedAt: restored.occurredAt,
          });
        }
        assert.isBelow(
          republished,
          failureEvents.findIndex(
            (event) => event.type === "run.updated" && event.payload.status === "failed",
          ),
        );
        return yield* orchestrator.getThreadProjection(rejectedThreadId);
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry(
            {
              name: "queued-handoff-rejection",
              runtimePolicyOverride: {
                cwd,
                approvalPolicy: "never",
                sandboxPolicy: {
                  type: "readOnly",
                  access: { type: "fullAccess" },
                  networkAccess: false,
                },
              },
            },
            layerRegistry,
          ),
        ),
      );
      assert.deepEqual(
        projection.runs.map((run) => run.status),
        ["completed", "failed", "completed"],
      );
      assert.equal(projection.runs[1]?.queuePosition, null);
      assert.equal(
        projection.attempts.find((attempt) => attempt.runId === projection.runs[1]?.id)?.status,
        "failed",
      );
      assert.equal(
        projection.nodes.find((node) => node.runId === projection.runs[1]?.id)?.status,
        "failed",
      );
      assert.equal(projection.thread.providerInstanceId, CODEX_MODEL_SELECTION.instanceId);
      assert.lengthOf(projection.contextHandoffs, 1);
      assert.include((yield* Ref.get(capturedTurns)).at(-1)!.text, "Unsupported Claude turn");
      const failureItem = projection.turnItems.find(
        (item) => item.type === "error" && item.runId === projection.runs[1]?.id,
      );
      assert.equal(
        failureItem?.type === "error" ? failureItem.failure.code : null,
        "context_handoff_unsupported",
      );
      assert.isBelow(
        projection.turnItems.find(
          (item) => item.type === "user_message" && item.messageId === rejectedMessageId,
        )!.ordinal,
        failureItem!.ordinal,
      );
      assert.isTrue(
        projection.visibleTurnItems.some(
          ({ item }) => item.type === "user_message" && item.messageId === rejectedMessageId,
        ),
      );
      assert.deepEqual(
        (yield* Ref.get(capturedTurns)).map((turn) => turn.driver),
        [CODEX_DRIVER, CODEX_DRIVER],
      );
    }),
  );

  it.live(
    "recovers large-native-retry failure without duplicating history in the same native thread",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("large-native-retry");
        const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
        const registry = ProviderAdapterRegistry.layerFromAdapters([
          makeTestAdapter({
            driver: CLAUDE_DRIVER,
            capabilities: ClaudeProviderCapabilities,
            modelSelection: CLAUDE_MODEL_SELECTION,
            capturedTurns,
            failSecondStart: true,
          }),
        ]);
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create"),
            threadId,
            projectId,
            createdBy: "user",
            creationSource: "web",
            title: "Retry on a large native thread",
            modelSelection: CLAUDE_MODEL_SELECTION,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
          });
          const dispatch = Effect.fn("dispatchRetry")(function* (
            text: string,
            status: "failed" | "completed",
          ) {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(text),
              threadId,
              messageId: MessageId.make(text),
              createdBy: "user",
              creationSource: "web",
              text,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
            });
            const saved = yield* waitForIdle(threadId);
            assert.equal(saved.runs.at(-1)?.status, status);
            return saved;
          });
          yield* dispatch("Original request with constraints", "completed");
          const failed = yield* dispatch("First target request", "failed");
          assert.isUndefined(failed.contextHandoffs.at(-1)?.delivery?.status);
          const target = failed.providerThreads[0]!;
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make("usage"),
                type: "provider-thread.updated",
                threadId,
                occurredAt: yield* DateTime.now,
                payload: { ...target, contextUsage: { usedTokens: 789_161, maxTokens: 1_000_000 } },
              },
            ],
          });
          const retried = yield* dispatch("Retry target request", "completed");
          const turns = yield* Ref.get(capturedTurns);
          assert.lengthOf(turns, 2);
          assert.isNotNull(turns[0]!.nativeThreadId);
          assert.equal(turns[1]!.nativeThreadId, turns[0]!.nativeThreadId);
          assert.include(turns[1]!.text, "First target request");
          assert.include(turns[1]!.text, "User message:\nRetry target request");
          assert.notInclude(turns[1]!.text, "Original request with constraints");
          assert.isFalse(retried.contextHandoffs.some((h) => h.strategy === "full_thread_summary"));
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              {
                name: "large-native-retry",
                runtimePolicyOverride: {
                  cwd,
                  approvalPolicy: "never",
                  sandboxPolicy: { type: "readOnly" },
                },
              },
              registry,
            ),
          ),
        );
      }),
  );
});
