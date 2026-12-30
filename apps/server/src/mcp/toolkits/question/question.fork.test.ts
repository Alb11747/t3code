import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { canonicalJsonDigest } from "@t3tools/contracts/canonicalDigest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  RuntimeRequestId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import * as ProviderReplayHarness from "../../../../testkit/ProviderReplayHarness.ts";
import { CodexProviderCapabilities } from "../../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "../../../orchestration-v2/CommandReceiptStore.ts";
import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../../../persistence/Sqlite.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import {
  type CapturedTurn,
  client,
  codexSelection,
  declaredFailure,
  makeDeterministicAdapter,
  parentThreadId as threadId,
  projectId,
  safeSteeringInstanceId as instanceId,
  waitForProjection,
} from "../../OrchestratorMcpToolkit.fork.testkit.ts";
import * as QuestionHandlers from "./handlers.fork.ts";
import { OPEN_CARD_NEXT, QuestionToolkit } from "./tools.fork.ts";

const modelSelection = { ...codexSelection, instanceId };

const invoke = (args: Record<string, unknown>) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((server) => server.callTool({ name: "t3_ask_user", arguments: args })),
    Effect.provideService(McpInvocationContext.McpInvocationContext, {
      environmentId: EnvironmentId.make("environment:ask-question"),
      requestNamespace: "ask-question",
      thread: { threadId, providerSessionId: "ask-question", providerInstanceId: instanceId },
      client: undefined,
      capabilities: new Set(["orchestration"] as const),
      issuedAt: 1,
    }),
    Effect.provideService(McpSchema.McpServerClient, client),
  );

const color = {
  question: "Which color?",
  options: [{ label: "Blue", description: "Recommended" }, { label: "Red" }],
};

/** Runs `body` against a real orchestrator whose thread has a turn running. */
const withRunningTurn = <A, E, R>(
  steers: Map<string, Deferred.Deferred<void>>,
  body: Effect.Effect<A, E, R>,
) =>
  Effect.gen(function* () {
    const cwd = yield* checkpointWorkspace("ask-question");
    const layerRegistry = ProviderAdapterRegistry.layerFromAdapters([
      makeDeterministicAdapter({
        instanceId,
        driver: ProviderDriverKind.make("codex"),
        capabilities: {
          ...CodexProviderCapabilities,
          turns: {
            ...CodexProviderCapabilities.turns,
            supportsActiveSteering: true,
            activeSteeringInterruptsTools: false,
          },
        },
        capturedTurns: yield* Ref.make<ReadonlyArray<CapturedTurn>>([]),
        shouldComplete: () => false,
        response: () => "",
        steerReceived: (steer) => steers.get(steer.message.text),
      }),
    ]);
    const settings = {
      providerInstances: { [instanceId]: { driver: "codex", enabled: true, config: {} } },
    };
    const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
      { name: "ask-question" },
      layerRegistry,
      { settings },
    );
    const layerThreads = ThreadManagementService.layer.pipe(
      Layer.provide(ServerSettings.layerTest(settings)),
      Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory))),
    );
    return yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      yield* orchestrator.dispatch({
        type: "thread.create",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make("ask-question:create"),
        threadId,
        projectId,
        title: "Coordinator",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: cwd,
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make("ask-question:start"),
        threadId,
        messageId: MessageId.make("ask-question:start"),
        text: "coordinate",
        attachments: [],
        modelSelection,
        dispatchMode: { type: "start_immediately" },
      });
      yield* waitForProjection(orchestrator, threadId, ({ providerTurns }) =>
        providerTurns.some((turn) => turn.status === "running"),
      );
      return yield* body;
    }).pipe(
      Effect.provide(
        McpHttpServer.toolkitRegistration(QuestionToolkit, QuestionHandlers.layer).pipe(
          Layer.provide(IdAllocator.layer),
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provideMerge(layerThreads),
          Layer.provideMerge(layerOrchestrator),
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer));

it.live("posts one card, keeps the turn running and delivers the answer into it", () => {
  const steers = new Map<string, Deferred.Deferred<void>>();
  return withRunningTurn(
    steers,
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      // Neither of two racing calls finds a card when it starts, yet one is posted.
      const [asked, raced] = yield* Effect.all(
        [invoke({ questions: [color] }), invoke({ questions: [color] })],
        { concurrency: 2 },
      );
      expect(asked.isError, JSON.stringify(asked.content)).toBe(false);
      const requestId = RuntimeRequestId.make(
        (asked.structuredContent as { requestId: string }).requestId,
      );
      expect(asked.structuredContent).toEqual({ requestId, next: OPEN_CARD_NEXT });
      expect(raced.structuredContent).toEqual({ requestId, next: OPEN_CARD_NEXT });

      const open = yield* orchestrator.getThreadProjection(threadId);
      const [run] = open.runs;
      const [turn] = open.providerTurns;
      expect(run?.status).toBe("running");
      // The asking run and its session, which decide where the answer goes.
      expect(open.nodes.find((node) => node.runtimeRequestId === requestId)).toMatchObject({
        runId: run?.id,
        providerThreadId: turn?.providerThreadId,
        providerTurnId: turn?.id,
        status: "waiting",
      });
      expect((yield* orchestrator.getThreadShell(threadId))?.pendingRuntimeRequest).toMatchObject({
        id: requestId,
        kind: "user_input",
        blocking: false,
      });

      expect((yield* invoke({ questions: [color] })).structuredContent).toEqual({
        requestId,
        next: OPEN_CARD_NEXT,
      });

      const other = yield* invoke({ questions: [{ question: "Which size?" }] });
      expect(other.structuredContent).toEqual({
        requestId: expect.any(String),
        openRequestIds: [requestId],
        next: OPEN_CARD_NEXT,
      });
      const otherId = (other.structuredContent as { requestId: string }).requestId;
      expect((yield* invoke({ withdraw: otherId })).isError).toBe(false);
      const withdrawn = yield* orchestrator.getThreadProjection(threadId);
      expect(
        withdrawn.runtimeRequests.filter((request) => request.status === "pending"),
      ).toMatchObject([{ id: requestId }]);
      expect(withdrawn.messages.filter((message) => message.role === "user")).toHaveLength(1);
      expect(declaredFailure(yield* invoke({ withdraw: otherId }))).toMatchObject({
        message: expect.stringContaining("already been answered"),
      });

      const received = yield* Deferred.make<void>();
      steers.set("Which color?\nBlue", received);
      yield* orchestrator.dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make("ask-question:answer"),
        threadId,
        requestId,
        answers: { "question-1": "Blue" },
      });
      yield* Deferred.await(received);
      expect((yield* orchestrator.getThreadProjection(threadId)).runs).toMatchObject([
        { id: run?.id, status: "running" },
      ]);
    }),
  );
});

it.live("holds back neither a scheduled check nor a linked owner's wait", () => {
  const steers = new Map<string, Deferred.Deferred<void>>();
  return withRunningTurn(
    steers,
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const { requestId } = (yield* invoke({ questions: [color] })).structuredContent as {
        requestId: string;
      };

      // `questionCursor` is the digest of the questions the linked owner already knows.
      expect(
        yield* threads.waitForThread({
          projectId,
          threadId,
          timeoutMs: 1_000,
          questionCursor: canonicalJsonDigest([]),
        }),
      ).toMatchObject({ pendingQuestionRequestIds: [requestId] });

      const received = yield* Deferred.make<void>();
      steers.set("scheduled check", received);
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make("ask-question:check"),
        threadId,
        messageId: MessageId.make("ask-question:check"),
        text: "scheduled check",
        attachments: [],
        modelSelection,
        dispatchMode: { type: "queue_after_active" },
      });
      const { runs } = yield* orchestrator.getThreadProjection(threadId);
      const queued = runs.find((run) => run.status === "queued");
      expect(
        yield* threads.steerQueuedRun({
          commandId: CommandId.make("ask-question:steer"),
          threadId,
          queuedRunId: queued!.id,
        }),
      ).toBe(true);
      yield* Deferred.await(received);
    }),
  );
});

it.live("posts no card once the turn has ended", () =>
  withRunningTurn(
    new Map(),
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const { runs } = yield* orchestrator.getThreadProjection(threadId);
      yield* orchestrator.dispatch({
        type: "run.interrupt",
        commandId: CommandId.make("ask-question:stop"),
        threadId,
        runId: runs[0]!.id,
      });
      // Stop is recorded but the provider may not have ended the turn yet: no card either way.
      expect(declaredFailure(yield* invoke({ questions: [color] }))).toMatchObject({
        code: "parent_not_active",
      });
      expect((yield* orchestrator.getThreadProjection(threadId)).runtimeRequests).toEqual([]);
    }),
  ),
);
