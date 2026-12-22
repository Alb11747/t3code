import type { HookInput, SDKMessage, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  ClaudeSettings,
  CommandId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  type RunId,
  ThreadId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ClaudeAdapterV2 from "./Adapters/ClaudeAdapter.ts";
import { batchItemText } from "./AgentMessageBatch.fork.ts";
import { selectBoundaryFyis } from "./FyiToolBoundary.fork.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as FyiFlush from "./FyiFlush.fork.ts";
import { isTimedInboxRun } from "./FyiInbox.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

// Fork: ordinary FYIs ride a Claude root tool batch's hook output. The real CLI attaches that
// output to the tool results it was already sending (loopback probe, 2026-12-17); here the fake
// SDK counts every prompt T3 writes, which must not grow.

const sessionId = "fyi-tool-boundary-session";
const settings = Schema.decodeSync(ClaudeSettings)({});
const modelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-sonnet-4-6",
};
const threadId = ThreadId.make("thread:fyi-tool-boundary");

const frame = (value: unknown) => value as SDKMessage;
const toolBatch = frame({
  type: "assistant",
  uuid: "batch",
  session_id: sessionId,
  parent_tool_use_id: null,
  message: {
    id: "tool-batch",
    role: "assistant",
    type: "message",
    model: modelSelection.model,
    content: [{ type: "tool_use", id: "build", name: "Bash", input: { command: "make" } }],
    stop_reason: "tool_use",
    stop_sequence: null,
    usage: { input_tokens: 1, output_tokens: 1 },
  },
});
const toolResult = frame({
  type: "user",
  uuid: "result-build",
  session_id: sessionId,
  parent_tool_use_id: null,
  message: {
    role: "user",
    content: [{ type: "tool_result", tool_use_id: "build", is_error: false, content: "ok" }],
  },
});
const turnResult = frame({
  type: "result",
  subtype: "success",
  uuid: "turn-result",
  session_id: sessionId,
  is_error: false,
  num_turns: 1,
  result: "",
  stop_reason: "end_turn",
  terminal_reason: "completed",
  permission_denials: [],
  duration_ms: 1,
  duration_api_ms: 1,
  total_cost_usd: 0,
  usage: { input_tokens: 1, output_tokens: 1 },
  modelUsage: {},
});

const rootBatch = (agentId?: string): HookInput => ({
  hook_event_name: "PostToolBatch",
  session_id: sessionId,
  transcript_path: "/repo/session.jsonl",
  cwd: "/repo",
  tool_calls: [],
  ...(agentId === undefined ? {} : { agent_id: agentId, agent_type: "general-purpose" }),
});

interface Scenario {
  readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
  readonly worker: EffectWorker.OrchestrationEffectWorkerV2["Service"];
  /** Every prompt T3 wrote to the CLI; each one costs a model request. */
  readonly prompts: ReadonlyArray<SDKUserMessage>;
  readonly sdk: Queue.Queue<SDKMessage>;
  readonly postToolBatch: (
    input: HookInput,
    signal?: AbortSignal,
  ) => Effect.Effect<Record<string, unknown>>;
  readonly sendFyi: (id: string, flushInMs?: number, expireInMs?: number) => Effect.Effect<void>;
  readonly dispatch: (
    command: Parameters<Orchestrator.OrchestratorV2["Service"]["dispatch"]>[0],
  ) => Effect.Effect<void>;
  readonly watch: (
    predicate: (event: OrchestrationV2DomainEvent) => boolean,
  ) => Effect.Effect<Fiber.Fiber<void>, never, Scope.Scope>;
  readonly projection: Effect.Effect<
    Effect.Success<ReturnType<Orchestrator.OrchestratorV2["Service"]["getThreadProjection"]>>
  >;
  /** Arms one-shot milestones in the projection store reads under test. */
  readonly probes: Probes;
  /** The production claim the hook calls, for settling outcomes the CLI decides. */
  readonly claim: ProviderContinuationRequests.ClaimBoundaryFyis;
  readonly flush: FyiFlush.FyiFlush["Service"];
  readonly lock: ThreadCommandExecutor.ThreadCommandExecutor["Service"];
  readonly parentId: Effect.Effect<RunId>;
  readonly makeFlush: Effect.Effect<FyiFlush.FyiFlush["Service"], never, Scope.Scope>;
}

interface Probes {
  /** The claim's message read under the thread lock: signals `reached`, then waits for `gate`. */
  claimRead?: { readonly reached: Deferred.Deferred<void>; readonly gate: Deferred.Deferred<void> };
  /** A FyiFlush pending-FYI read that found no timed FYI, so the watcher drops the thread. */
  flushRead?: Deferred.Deferred<void>;
}

/** A Claude turn running one tool batch, with the production FYI claim behind its hook. */
const withRunningTurn = <A, E>(
  name: string,
  body: (scenario: Scenario) => Effect.Effect<A, E, Scope.Scope>,
  startTimers = true,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const cwd = yield* checkpointWorkspace(name);
      const sdk = yield* Queue.unbounded<SDKMessage>();
      const prompts: SDKUserMessage[] = [];
      const probes: Probes = {};
      let opened: ClaudeAdapterV2.ClaudeAgentSdkQueryOptions | undefined;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const random = yield* SecureRandom.SecureRandom;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const registry = Layer.unwrap(
        Effect.gen(function* () {
          const continuationRequests =
            yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const adapter = yield* ClaudeAdapterV2.makeClaudeAdapter({
            instanceId: modelSelection.instanceId,
            settings,
            environment: {},
            attachmentsDir: cwd,
            fileSystem,
            path,
            random,
            idAllocator,
            continuationRequests,
            queryRunner: {
              allocateSessionId: Effect.succeed(sessionId),
              open: (input) =>
                Effect.sync(() => {
                  opened = input.options;
                  return {
                    messages: Stream.fromQueue(sdk),
                    offer: (message, onQueued, handoff) =>
                      Effect.sync(() => {
                        prompts.push(message);
                        onQueued?.();
                        if (handoff === undefined) return;
                        if (handoff.isCurrent()) {
                          handoff.onPulled();
                          handoff.onConsumed();
                        } else handoff.onDiscarded();
                      }),
                    setModel: () => Effect.void,
                    applyFlagSettings: () => Effect.void,
                    setPermissionMode: () => Effect.void,
                    renameSession: () => Effect.void,
                    backgroundTasks: () => Effect.succeed(false),
                    mcpServerStatus: Effect.succeed([]),
                    hasListeningServer: Effect.succeed(false),
                    readMcpResource: () => Effect.die("unexpected MCP resource read"),
                    callMcpTool: () => Effect.die("unexpected MCP tool call"),
                    mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
                    mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
                    reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
                    listPermissionRules: Effect.die("unexpected permission rules read"),
                    stopTask: () => Effect.void,
                    interrupt: Effect.die("FYI delivery must never interrupt"),
                    close: Effect.void,
                  };
                }),
              forkSession: () => Effect.die("unused"),
              subagentLaunchToolUseId: () => Effect.succeed(null),
              subagentModel: () => Effect.succeed(null),
              assertComplete: Effect.void,
            },
          });
          return ProviderAdapterRegistry.layerSingle(adapter);
        }),
      ).pipe(Layer.provide(NodeServices.layer));
      return yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const flush = yield* FyiFlush.make;
        if (startTimers) yield* flush.start();
        const lock = yield* ThreadCommandExecutor.ThreadCommandExecutor;
        const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
          orchestrator.streamDomainEvents.pipe(
            Stream.filter(predicate),
            Stream.take(1),
            Stream.runDrain,
            Effect.orDie,
            Effect.forkScoped,
          );
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create"),
          threadId,
          projectId: ProjectId.make("project:fyi-tool-boundary"),
          title: "FYI tool boundary",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        const running = yield* watch(
          (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
        );
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("first"),
          threadId,
          messageId: MessageId.make("first"),
          text: "Build it.",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        yield* Fiber.join(running);
        const tool = yield* watch(
          (event) =>
            event.type === "turn-item.updated" && event.payload.nativeItemRef?.nativeId === "build",
        );
        yield* Queue.offer(
          sdk,
          frame({
            type: "system",
            subtype: "init",
            capabilities: ["interrupt_cancel_queued_v1"],
            user_message_uuid: prompts[0]?.uuid,
            session_id: sessionId,
          }),
        );
        yield* Queue.offer(sdk, toolBatch);
        yield* Fiber.join(tool);
        const hook = opened?.hooks?.PostToolBatch?.[0]?.hooks[0];
        if (hook === undefined) return yield* Effect.die("no PostToolBatch hook");
        return yield* body({
          orchestrator,
          worker,
          prompts,
          sdk,
          postToolBatch: (input, signal) =>
            Effect.promise((own) => hook(input, undefined, { signal: signal ?? own })).pipe(
              Effect.map((output) => output as Record<string, unknown>),
            ),
          sendFyi: (id, flushInMs, expireInMs) =>
            Effect.gen(function* () {
              const now = yield* DateTime.now;
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`fyi:${id}`),
                messageId: MessageId.make(id),
                threadId,
                text: `Update ${id}`,
                attachments: [],
                dispatchMode: { type: "queue_after_active" },
                createdBy: "agent",
                creationSource: "mcp",
                inboxOnly: true,
                ...(expireInMs === undefined
                  ? {}
                  : { inboxExpiresAt: DateTime.add(now, { milliseconds: expireInMs }) }),
                ...(flushInMs === undefined
                  ? {}
                  : { inboxFlushAt: DateTime.add(now, { milliseconds: flushInMs }) }),
              });
            }).pipe(Effect.orDie),
          dispatch: (command) => orchestrator.dispatch(command).pipe(Effect.asVoid, Effect.orDie),
          watch,
          projection: orchestrator.getThreadProjection(threadId).pipe(Effect.orDie),
          probes,
          claim: (input) => requests.claimBoundaryFyis?.(input) ?? Effect.undefined,
          flush,
          lock,
          parentId: orchestrator.getThreadProjection(threadId).pipe(
            Effect.map((projection) => projection.runs[0]!.id),
            Effect.orDie,
          ),
          makeFlush: FyiFlush.make.pipe(
            Effect.tap((made) => made.start()),
            Effect.provideService(Orchestrator.OrchestratorV2, orchestrator),
            Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
          ),
        });
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry({ name }, registry, {
            runEffectWorker: false,
            wrapProjectionStore: (store) => ({
              ...store,
              getMessagesById: (id, messageIds) => {
                const probe = probes.claimRead;
                if (probe === undefined || id !== threadId)
                  return store.getMessagesById(id, messageIds);
                delete probes.claimRead;
                return Deferred.succeed(probe.reached, undefined).pipe(
                  Effect.andThen(Deferred.await(probe.gate)),
                  Effect.andThen(store.getMessagesById(id, messageIds)),
                );
              },
              getThreadRecords: ((id, kinds, filter) => {
                const read = store.getThreadRecords(id, kinds, filter);
                const probe = probes.flushRead;
                if (probe === undefined || filter?.runStatuses?.includes("waiting") !== true)
                  return read;
                return read.pipe(
                  Effect.tap((records) => {
                    const runs = (records as { readonly runs?: ReadonlyArray<OrchestrationV2Run> })
                      .runs;
                    if (runs === undefined || runs.some(isTimedInboxRun)) return Effect.void;
                    delete probes.flushRead;
                    return Deferred.succeed(probe, undefined);
                  }),
                );
              }) as typeof store.getThreadRecords,
            }),
            settings: {
              providerInstances: {
                [modelSelection.instanceId]: {
                  driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                  config: { steerDelivery: "toolBoundary" },
                },
              },
            },
          }),
        ),
      );
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(IdAllocator.layer, McpProviderSessions.layer).pipe(
        Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
  );

const additionalContext = (output: Record<string, unknown>) =>
  (output.hookSpecificOutput as { readonly additionalContext?: string } | undefined)
    ?.additionalContext;

const fyiRun = (projection: Effect.Success<Scenario["projection"]>, id: string) =>
  projection.runs.find((run) => run.userMessageId === MessageId.make(id));

/** Ends the turn and lets every queued start run, as the server would. */
const finishTurn = (scenario: Scenario) =>
  Effect.gen(function* () {
    const parent = (yield* scenario.projection).runs[0]!;
    const finished = yield* scenario.watch(
      (event) =>
        event.type === "run.updated" &&
        event.payload.id === parent.id &&
        event.payload.status === "completed",
    );
    yield* Queue.offer(scenario.sdk, toolResult);
    yield* Queue.offer(scenario.sdk, turnResult);
    yield* Fiber.join(finished);
    yield* scenario.worker.drain();
    yield* scenario.orchestrator.resumeQueuedRuns;
    yield* scenario.worker.drain();
  });

// Paired: the same scripted turn, with the FYI pending at the boundary or arriving after it.
it.effect.each(["at the boundary", "after the boundary"] as const)(
  "an FYI pending %s costs no prompt, turn or interrupt",
  (when) =>
    withRunningTurn(`fyi-boundary-${when.replaceAll(" ", "-")}`, (scenario) =>
      Effect.gen(function* () {
        if (when === "at the boundary") yield* scenario.sendFyi("fyi-a", 60 * 60_000);
        const settled =
          when === "at the boundary"
            ? yield* scenario.watch(
                (event) =>
                  event.type === "run.updated" &&
                  event.payload.userMessageId === MessageId.make("fyi-a") &&
                  event.payload.status === "cancelled",
              )
            : undefined;
        const output = yield* scenario.postToolBatch(rootBatch());
        if (settled !== undefined) yield* Fiber.join(settled);
        if (when === "after the boundary") yield* scenario.sendFyi("fyi-a", 60 * 60_000);
        yield* finishTurn(scenario);

        const after = yield* scenario.projection;
        assert.lengthOf(scenario.prompts, 1);
        assert.lengthOf(after.providerTurns, 1);
        assert.lengthOf(
          after.runs.filter((run) => run.startedAt !== null),
          1,
        );
        const fyi = fyiRun(after, "fyi-a")!;
        if (when === "at the boundary") {
          assert.include(additionalContext(output) ?? "", "Update fyi-a");
          assert.equal(fyi.status, "cancelled");
          const parent = after.runs[0]!;
          assert.equal(
            after.messages.find((message) => message.id === MessageId.make("fyi-a"))?.runId,
            parent.id,
          );
          const item = after.turnItems.find(
            (row) => row.type === "notification" && row.runId === parent.id,
          );
          assert.equal(item?.status, "completed");
          assert.equal(item?.type === "notification" ? item.source.kind : undefined, "agent_fyi");
          // A later prompt restoring the original batch cannot pick it up again.
          assert.notInclude(parent.queuedReportMessageIds ?? [], MessageId.make("fyi-a"));
          assert.isUndefined(
            (parent.queuedBatchMembers ?? []).find((member) => member.runId === fyi.id),
          );
        } else {
          assert.isUndefined(additionalContext(output));
          // fyi-wake: still pending, deadline intact, no turn started for it.
          assert.equal(fyi.status, "queued");
          assert.isDefined(fyi.inboxFlushAt);
        }
      }),
    ),
);

it.effect("a native subagent's tool batch never takes the parent's FYIs", () =>
  withRunningTurn("fyi-boundary-subagent", (scenario) =>
    Effect.gen(function* () {
      yield* scenario.sendFyi("fyi-sub");
      const output = yield* scenario.postToolBatch(rootBatch("agent-1"));
      assert.isUndefined(additionalContext(output));
      const fyi = fyiRun(yield* scenario.projection, "fyi-sub")!;
      assert.equal(fyi.status, "queued");
      assert.notEqual(fyi.deliveryUncertain, true);
    }),
  ),
);

it.effect("hook and prompt skip expired FYIs before timer recovery and keep live neighbors", () =>
  withRunningTurn(
    "fyi-expiry-gap",
    (scenario) =>
      Effect.gen(function* () {
        yield* scenario.sendFyi("expired-hook", undefined, 100);
        yield* scenario.sendFyi("live-hook", undefined, 5000);
        yield* TestClock.adjust(100);
        const text = additionalContext(yield* scenario.postToolBatch(rootBatch())) ?? "";
        assert.include(text, "Update live-hook");
        assert.notInclude(text, "Update expired-hook");
        yield* finishTurn(scenario);
        yield* scenario.sendFyi("expired-prompt", undefined, 100);
        yield* scenario.sendFyi("live-prompt");
        yield* TestClock.adjust(100);
        yield* scenario.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("next"),
          threadId,
          messageId: MessageId.make("next"),
          text: "Next.",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* scenario.worker.drain();
        const prompt = JSON.stringify(scenario.prompts[1]);
        assert.include(prompt, "Update live-prompt");
        assert.notInclude(prompt, "Update expired");
      }),
    false,
  ),
);

it.effect("competing boundaries deliver each FYI once", () =>
  withRunningTurn("fyi-boundary-competing", (scenario) =>
    Effect.gen(function* () {
      yield* scenario.sendFyi("fyi-one");
      yield* scenario.sendFyi("fyi-two");
      const settled = yield* scenario.watch(
        (event) =>
          event.type === "run.updated" &&
          event.payload.userMessageId === MessageId.make("fyi-two") &&
          event.payload.status === "cancelled",
      );
      const outputs = yield* Effect.all(
        [scenario.postToolBatch(rootBatch()), scenario.postToolBatch(rootBatch())],
        { concurrency: "unbounded" },
      );
      yield* Fiber.join(settled);
      const texts = outputs.flatMap((output) => additionalContext(output) ?? []);
      assert.lengthOf(texts, 1);
      assert.include(texts[0]!, "Update fyi-one");
      assert.include(texts[0]!, "Update fyi-two");
      const after = yield* scenario.projection;
      assert.lengthOf(
        after.turnItems.filter((item) => item.type === "notification"),
        2,
      );
      assert.lengthOf(scenario.prompts, 1);
    }),
  ),
);

const claimAtLiveTurn = (scenario: Scenario) =>
  Effect.gen(function* () {
    const before = yield* scenario.projection;
    return yield* scenario.claim({
      threadId,
      runId: before.runs[0]!.id,
      providerTurnId: before.providerTurns[0]!.id,
      maxChars: 8_000,
    });
  });

it.effect("output that never returned restores the FYI with its place and deadline", () =>
  withRunningTurn("fyi-boundary-abort", (scenario) =>
    Effect.gen(function* () {
      yield* scenario.sendFyi("fyi-abort", 30 * 60_000);
      const before = fyiRun(yield* scenario.projection, "fyi-abort")!;
      const claimed = yield* claimAtLiveTurn(scenario);
      assert.equal(claimed?.count, 1);
      const held = fyiRun(yield* scenario.projection, "fyi-abort")!;
      assert.equal(held.status, "queued");
      assert.equal(held.deliveryUncertain, true);
      assert.equal(held.queueHeld, true);
      // While unconfirmed no other boundary can take it.
      assert.isUndefined(yield* claimAtLiveTurn(scenario));
      yield* claimed!.settle("not_handed_off");
      // A second settlement is ignored.
      yield* claimed!.settle("handed_off");
      const after = fyiRun(yield* scenario.projection, "fyi-abort")!;
      assert.equal(after.status, "queued");
      assert.notEqual(after.queueHeld, true);
      assert.notEqual(after.deliveryUncertain, true);
      assert.equal(after.queuePosition, before.queuePosition);
      assert.deepEqual(after.inboxFlushAt, before.inboxFlushAt);
      // Restored, the next boundary delivers it.
      assert.include(
        additionalContext(yield* scenario.postToolBatch(rootBatch())) ?? "",
        "Update fyi-abort",
      );
    }),
  ),
);

it.effect("an unconfirmed handoff stays visible and is never replayed", () =>
  withRunningTurn("fyi-boundary-uncertain", (scenario) =>
    Effect.gen(function* () {
      yield* scenario.sendFyi("fyi-uncertain", 60_000);
      yield* scenario.sendFyi("expiry-uncertain", undefined, 100);
      // Claimed and returned, then the settlement never ran (a crash or an abort after return).
      assert.equal((yield* claimAtLiveTurn(scenario))?.count, 2);
      yield* TestClock.adjust(100);
      yield* finishTurn(scenario);
      yield* scenario.orchestrator.recoverDelegatedTasks;
      yield* scenario.orchestrator.resumeQueuedRuns;
      yield* scenario.worker.drain();
      const after = yield* scenario.projection;
      assert.equal(fyiRun(after, "expiry-uncertain")?.deliveryUncertain, true);
      assert.equal(fyiRun(after, "expiry-uncertain")?.status, "queued");
      const fyi = fyiRun(after, "fyi-uncertain")!;
      assert.equal(fyi.status, "queued");
      assert.equal(fyi.deliveryUncertain, true);
      assert.isNull(fyi.startedAt);
      assert.lengthOf(scenario.prompts, 1);
      assert.lengthOf(after.providerTurns, 1);
      // A later prompt does not fold it in either.
      const second = yield* scenario.watch(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      );
      yield* scenario.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("second"),
        threadId,
        messageId: MessageId.make("second"),
        text: "Next.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* scenario.worker.drain();
      yield* Fiber.join(second);
      assert.lengthOf(scenario.prompts, 2);
      assert.notInclude(JSON.stringify(scenario.prompts[1]), "Update fyi-uncertain");
      assert.equal(fyiRun(yield* scenario.projection, "fyi-uncertain")?.deliveryUncertain, true);
    }),
  ),
);

const fyiEvent =
  (id: string, predicate: (run: OrchestrationV2Run) => boolean) =>
  (event: OrchestrationV2DomainEvent) =>
    event.type === "run.updated" &&
    event.payload.userMessageId === MessageId.make(id) &&
    predicate(event.payload);

it.effect("a claim that outlives the hook budget is restored, not stranded", () =>
  withRunningTurn("fyi-boundary-timeout", (scenario) =>
    Effect.gen(function* () {
      yield* scenario.sendFyi("fyi-late", 30 * 60_000);
      const before = fyiRun(yield* scenario.projection, "fyi-late")!;
      // The claim stalls under the thread lock, after the budget's timer started.
      const probe = { reached: yield* Deferred.make<void>(), gate: yield* Deferred.make<void>() };
      scenario.probes.claimRead = probe;
      const claimed = yield* scenario.watch(
        fyiEvent("fyi-late", (run) => run.deliveryUncertain === true),
      );
      const restored = yield* scenario.watch(
        fyiEvent("fyi-late", (run) => run.queueHeld === false),
      );
      const output = yield* scenario.postToolBatch(rootBatch()).pipe(Effect.forkScoped);
      yield* Deferred.await(probe.reached);
      yield* TestClock.adjust(Duration.seconds(91));
      assert.isUndefined(additionalContext(yield* Fiber.join(output)));
      // The budget returned {}; the claim still commits, then sees the hook closed and restores.
      yield* Deferred.succeed(probe.gate, undefined);
      yield* Fiber.join(claimed);
      yield* Fiber.join(restored);
      const after = fyiRun(yield* scenario.projection, "fyi-late")!;
      assert.equal(after.status, "queued");
      assert.notEqual(after.deliveryUncertain, true);
      assert.equal(after.queuePosition, before.queuePosition);
      assert.deepEqual(after.inboxFlushAt, before.inboxFlushAt);
      assert.include(
        additionalContext(yield* scenario.postToolBatch(rootBatch())) ?? "",
        "Update fyi-late",
      );
    }),
  ),
);

it.effect("a restored timed FYI still flushes at its deadline", () =>
  withRunningTurn("fyi-boundary-rearm", (scenario) =>
    Effect.gen(function* () {
      yield* scenario.sendFyi("fyi-rearm", 5 * 60_000);
      // The claim hides the thread's only deadline, so the flush watcher lets the thread go.
      const dropped = yield* Deferred.make<void>();
      scenario.probes.flushRead = dropped;
      const claimed = yield* claimAtLiveTurn(scenario);
      yield* Deferred.await(dropped);
      yield* claimed!.settle("not_handed_off");
      yield* finishTurn(scenario);
      const started = yield* scenario.watch(fyiEvent("fyi-rearm", (run) => run.inboxOnly !== true));
      yield* TestClock.adjust(Duration.minutes(6));
      yield* Fiber.join(started);
      yield* scenario.worker.drain();
      assert.lengthOf(scenario.prompts, 2);
      assert.include(JSON.stringify(scenario.prompts[1]), "Update fyi-rearm");
    }),
  ),
);

it.effect("a deadline consumed at a boundary never wakes the thread", () =>
  withRunningTurn("fyi-boundary-deadline", (scenario) =>
    Effect.gen(function* () {
      yield* scenario.sendFyi("fyi-due", 5 * 60_000);
      const settled = yield* scenario.watch(
        fyiEvent("fyi-due", (run) => run.status === "cancelled"),
      );
      assert.include(
        additionalContext(yield* scenario.postToolBatch(rootBatch())) ?? "",
        "Update fyi-due",
      );
      yield* Fiber.join(settled);
      yield* finishTurn(scenario);
      yield* TestClock.adjust(Duration.minutes(10));
      yield* scenario.worker.drain();
      assert.isUndefined(yield* scenario.flush.nextDeadline(threadId));
      assert.isFalse(yield* scenario.flush.flush(threadId));
      assert.lengthOf(scenario.prompts, 1);
      assert.lengthOf((yield* scenario.projection).providerTurns, 1);
    }),
  ),
);

it.effect("a steer and an FYI share one boundary without another request", () =>
  withRunningTurn("fyi-boundary-steer", (scenario) =>
    Effect.gen(function* () {
      yield* scenario.sendFyi("fyi-mixed");
      yield* scenario.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("steer"),
        threadId,
        messageId: MessageId.make("steer"),
        text: "Change direction.",
        attachments: [],
        dispatchMode: { type: "steer_active", targetRunId: yield* scenario.parentId },
        createdBy: "user",
        creationSource: "web",
      });
      yield* scenario.worker.drain();
      assert.lengthOf(scenario.prompts, 1);
      const settled = yield* scenario.watch(
        fyiEvent("fyi-mixed", (run) => run.status === "cancelled"),
      );
      const output = yield* scenario.postToolBatch(rootBatch());
      yield* Fiber.join(settled);
      // The steer is boundary input on the same request; the FYI rides the hook output.
      assert.lengthOf(scenario.prompts, 2);
      assert.equal(scenario.prompts[1]!.priority, "next");
      assert.include(JSON.stringify(scenario.prompts[1]), "Change direction.");
      assert.notInclude(JSON.stringify(scenario.prompts[1]), "Update fyi-mixed");
      assert.include(additionalContext(output) ?? "", "Update fyi-mixed");
      yield* finishTurn(scenario);
      assert.lengthOf(scenario.prompts, 2);
      assert.lengthOf((yield* scenario.projection).providerTurns, 1);
    }),
  ),
);

it.effect.each([
  ["edited", "handed_off"],
  ["edited", "not_handed_off"],
  ["cancelled", "handed_off"],
] as const)(
  "an FYI %s during its handoff is left as the person made it (%s)",
  ([change, outcome]) =>
    withRunningTurn(`fyi-boundary-${change}-${outcome}`, (scenario) =>
      Effect.gen(function* () {
        yield* scenario.sendFyi("fyi-change", 30 * 60_000);
        const claimed = yield* claimAtLiveTurn(scenario);
        const run = fyiRun(yield* scenario.projection, "fyi-change")!;
        yield* scenario.dispatch(
          change === "edited"
            ? {
                type: "queued-run.edit",
                commandId: CommandId.make("edit"),
                threadId,
                runId: run.id,
                text: "Edited while delivering",
              }
            : {
                type: "queued-run.cancel",
                commandId: CommandId.make("cancel"),
                threadId,
                runId: run.id,
              },
        );
        yield* claimed!.settle(outcome);
        const after = yield* scenario.projection;
        // Never recorded as attached with text the agent did not get.
        assert.lengthOf(
          after.turnItems.filter((item) => item.type === "notification"),
          0,
        );
        const current = fyiRun(after, "fyi-change")!;
        if (change === "edited") {
          // Not released either: edited text waits for the person, never for automatic delivery.
          assert.equal(current.status, "queued");
          assert.equal(current.deliveryUncertain, true);
          assert.equal(current.queueHeld, true);
          assert.equal(
            after.messages.find((message) => message.id === MessageId.make("fyi-change"))?.text,
            "Edited while delivering",
          );
          assert.isUndefined(additionalContext(yield* scenario.postToolBatch(rootBatch())));
        } else assert.equal(current.status, "cancelled");
      }),
    ),
);

describe("selectBoundaryFyis", () => {
  const at = (ms: number) => DateTime.makeUnsafe(ms);
  const fyi = (
    id: string,
    message: Record<string, unknown> = {},
    run: Record<string, unknown> = {},
  ) => ({
    run: {
      id: `run:${id}`,
      userMessageId: MessageId.make(id),
      status: "queued",
      inboxOnly: true,
      ...run,
    } as unknown as OrchestrationV2Run,
    message: {
      id: MessageId.make(id),
      text: `Update ${id}`,
      attachments: [],
      createdBy: "agent",
      creationSource: "mcp",
      createdAt: at(Number(id.replace(/\D/g, "") || "0")),
      ...message,
    } as unknown as OrchestrationV2ConversationMessage,
  });
  const select = (entries: ReadonlyArray<ReturnType<typeof fyi>>, maxChars = 8_000) =>
    selectBoundaryFyis(
      entries.map(({ run }) => run),
      new Map(entries.map(({ message }) => [message.id, message])),
      maxChars,
    ).map(({ message }) => message.id);

  it("takes only ordinary direct FYIs, in arrival order", () => {
    assert.deepEqual(
      select([
        fyi("m3"),
        fyi("m1"),
        fyi("m4", { notification: { source: { kind: "reporting_thread" } } }),
        fyi("m5", { delegatedCompletion: {} }),
        fyi("m6", { scheduledTaskId: "task" }),
        fyi("m7", { createdBy: "user", creationSource: "web" }),
        fyi("m8", { text: "/compact" }),
        fyi("m9", { attachments: [{ id: "a" }] }),
        fyi("m10", {}, { deliveryUncertain: true }),
        fyi("m11", {}, { queueHeld: true }),
        fyi("m12", {}, { inboxOnly: undefined }),
        fyi("m2"),
      ]),
      [MessageId.make("m1"), MessageId.make("m2"), MessageId.make("m3")],
    );
  });

  it("stops at the first FYI that would pass the cap, counted as the CLI counts", () => {
    const block = (id: string) => batchItemText(fyi(id).message).length;
    const cap = block("m1") + 2 + block("m2");
    assert.deepEqual(select([fyi("m1"), fyi("m2"), fyi("m3")], cap), [
      MessageId.make("m1"),
      MessageId.make("m2"),
    ]);
    // An oversized first FYI blocks the rest rather than letting later ones jump ahead.
    const wide = fyi("m1", { text: "😀".repeat(4_000) });
    assert.deepEqual(select([wide, fyi("m2")]), []);
  });
});
