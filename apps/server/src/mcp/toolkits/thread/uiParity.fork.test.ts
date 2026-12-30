import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  TurnItemId,
  EventId,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { UsageWindowKey } from "@t3tools/contracts/threadAccount.fork";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import { PeerForwarding } from "../../../peer/PeerForwarding.ts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import { CodexProviderCapabilities } from "../../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import { batchItemText } from "../../../orchestration-v2/AgentMessageBatch.fork.ts";
import * as CommandReceiptStore from "../../../orchestration-v2/CommandReceiptStore.ts";
import * as EventSink from "../../../orchestration-v2/EventSink.ts";
import { OrchestratorV2 } from "../../../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../../../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadSearch from "../../../orchestration-v2/ThreadSearch.ts";
import * as ProviderReplayHarness from "../../../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../../../persistence/Sqlite.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.fork.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

// Fork: the thread menu's auto-settle, the queue's Send now and per-window usage-reset snoozes,
// driven through the real thread tools against a real orchestrator.

const instanceId = ProviderInstanceId.make("codex");
const otherInstanceId = ProviderInstanceId.make("codex-other");
const claudeId = ProviderInstanceId.make("custom-claude");
const providers = [instanceId, otherInstanceId, claudeId].map((id) => ({
  instanceId: id,
  driver: ProviderDriverKind.make(id === claudeId ? "claudeAgent" : "codex"),
  enabled: true,
  installed: true,
  version: null,
  status: "ready" as const,
  auth: { status: "authenticated" as const },
  checkedAt: "2026-06-01T12:00:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
}));
const threadId = ThreadId.make("thread:ui-parity");
const resetsAt = "2026-12-02T15:00:00.000Z";
const layerDatabase = SqlitePersistence.layerMemory;
const layerOrchestration = ThreadManagement.layer.pipe(
  Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
  Layer.provideMerge(
    Layer.mergeAll(
      layerDatabase,
      ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer), Layer.provide(layerDatabase)),
      ProviderReplayHarness.layerWithRegistry(
        { name: "ui-parity" },
        ProviderAdapterRegistry.layerFromAdapters(
          providers.map(
            ({ instanceId: id, driver }) =>
              ({
                instanceId: id,
                driver,
                getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
                planSelectionTransition: () =>
                  Effect.succeed({ type: "apply_on_next_turn" as const }),
                openSession: () => Effect.die("No provider process needed for these commands"),
              }) as ProviderAdapter.ProviderAdapter["Service"],
          ),
        ),
        { databaseLayer: layerDatabase, runEffectWorker: false },
      ),
      ServerSettings.layerTest({
        providerInstances: { [claudeId]: { driver: "claudeAgent", enabled: true, config: {} } },
      }),
    ),
  ),
);
const resetWindows: Array<UsageWindowKey | undefined> = [];
const accountCalls: Array<{ readonly method: "set" | "move"; readonly account: unknown }> = [];
const layerTest = McpHttpServer.layerThreadToolkit.pipe(
  Layer.provide(Layer.mock(PeerForwarding)({})),
  Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
  Layer.provide(NodeCrypto.layer),
  Layer.provide(
    Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed(providers) }),
  ),
  Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
  Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
  Layer.provide(Layer.mock(ThreadSearch.ThreadSearch)({})),
  Layer.provide(
    Layer.mock(ThreadAccountService.ThreadAccounts)({
      state: () => Effect.succeed(null),
      set: (input) =>
        Effect.sync(() => void accountCalls.push({ method: "set", account: input.account })),
      move: (input) =>
        Effect.sync(() => accountCalls.push({ method: "move", account: input.account })).pipe(
          Effect.as("pending" as const),
        ),
      workBlockingMove: () => Effect.succeed(["Run the tests"]),
      usageResetAt: (_threadId, window) =>
        Effect.sync(() => {
          resetWindows.push(window);
          return { resetsAt };
        }),
    }),
  ),
  Layer.provideMerge(layerOrchestration),
);

const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("environment:ui-parity"),
  requestNamespace: "client:ui-parity",
  thread: undefined,
  client: { sessionId: "ui-parity", label: "ui-parity", access: "full-access", linked: false },
  capabilities: new Set(["orchestration"]),
  issuedAt: 0,
};
const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "ui-parity", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "ui-parity", version: "1" },
  },
  getClient: Effect.die("unused"),
});
const call = (name: string, args: Record<string, unknown>, invocation = scope) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((server) => server.callTool({ name, arguments: { threadId, ...args } })),
    Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
    Effect.provideService(McpSchema.McpServerClient, client),
  );
const succeeded = (result: McpSchema.CallToolResult) => {
  const { isError, value } = resultOf(result);
  return isError ? value : "ok";
};
const resultOf = (result: McpSchema.CallToolResult) => {
  const text = result.content[0];
  return {
    isError: result.isError === true,
    value: text?.type === "text" ? JSON.parse(text.text) : result.structuredContent,
  };
};

it.layer(layerTest)("thread tools match the thread menu and queue", (it) => {
  it.effect.each(["queued", "held", "empty", "cancelled", "reverse", "forward"] as const)(
    "defers a busy thread's own provider switch (%s)",
    (scenario) =>
      Effect.gen(function* () {
        const threads = yield* ThreadManagement.ThreadManagementService;
        const id = ThreadId.make(`thread:self-switch:${scenario}`);
        const active = {
          instanceId: scenario === "reverse" ? claudeId : instanceId,
          model: "test",
        };
        const pending = {
          instanceId:
            scenario === "forward" || scenario === "cancelled" ? claudeId : otherInstanceId,
          model: "test",
        };
        const create = (threadId: ThreadId) =>
          threads.dispatch({
            type: "thread.create",
            commandId: CommandId.make(`create:${threadId}`),
            projectId: ProjectId.make("project:ui-parity"),
            threadId,
            title: "Self switch",
            modelSelection: active,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
          });
        yield* create(id);
        yield* threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`dispatch:self-switch:${scenario}`),
          messageId: MessageId.make(`message:self-switch:${scenario}`),
          threadId: id,
          text: "Switch after this turn",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const self = {
          ...scope,
          client: undefined,
          thread: {
            threadId: id,
            providerInstanceId: active.instanceId,
            providerSessionId: "self",
          },
        };
        const configure = (args: Record<string, unknown>, invocation = scope) =>
          call("t3_thread_configure", { threadId: id, ...args }, invocation).pipe(
            Effect.map(resultOf),
          );
        expect((yield* configure({ modelSelection: pending })).isError).toBe(true);
        const linked = { ...scope, client: { ...scope.client!, linked: true } };
        expect((yield* configure({ modelSelection: pending }, linked)).isError).toBe(true);
        if (scenario === "forward") {
          const other = ThreadId.make("thread:other");
          yield* create(other);
          const outside = yield* configure({ threadId: other, modelSelection: pending }, self);
          expect(outside).toMatchObject({ isError: false, value: { modelSelection: pending } });
          expect(outside.value).not.toHaveProperty("handoffRequest");
        }
        if (scenario === "cancelled") {
          const modelOnly = yield* configure(
            { modelSelection: { ...active, model: "other" } },
            self,
          );
          expect(modelOnly.isError).toBe(false);
          expect(modelOnly.value).not.toHaveProperty("handoffRequest");
          expect((yield* configure({ modelSelection: active }, self)).isError).toBe(false);
        }
        const funding = { codexFunding: "plan-only", codexQuotaWait: "until-reset" };
        const result = yield* configure(
          {
            modelSelection: pending,
            ...funding,
            compactionLimits: { reminder: 150_000 },
            ...(scenario === "queued" ? { account: "test@example.com" } : {}),
          },
          self,
        );
        if (scenario === "queued") {
          expect(accountCalls.pop()).toEqual({ method: "set", account: "test@example.com" });
        }
        expect(result).toMatchObject({
          isError: false,
          value: { modelSelection: active, pendingModelSelection: pending },
        });
        if (pending.instanceId !== claudeId)
          expect(result.value).not.toHaveProperty("handoffRequest");
        else expect(result.value.handoffRequest).toContain("## Handoff");
        expect((yield* configure({}, self)).value).not.toHaveProperty("handoffRequest");
        expect((yield* configure({})).value).toMatchObject({
          modelSelection: active,
          pendingModelSelection: pending,
          compactionLimits: { reminder: { saved: 150_000 } },
          ...funding,
        });
        if (scenario === "cancelled") {
          const cancel = yield* configure({ modelSelection: active });
          expect(cancel.isError).toBe(false);
          expect(cancel.value).not.toHaveProperty("handoffRequest");
          expect((yield* configure({})).value).not.toHaveProperty("pendingModelSelection");
        }
        for (const key of scenario === "queued" || scenario === "held" ? ["first", "second"] : []) {
          yield* threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`dispatch:self-switch:${scenario}:${key}`),
            messageId: MessageId.make(`message:self-switch:${scenario}:${key}`),
            threadId: id,
            text: key,
            ...(key === "first" ? { modelSelection: active } : {}),
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        }
        const orchestrator = yield* OrchestratorV2;
        yield* orchestrator.resumeQueuedRuns;
        const before = yield* threads.getThreadProjection(id);
        expect(before.thread.modelSelection).toEqual(active);
        const running = before.runs[0]!;
        const now = yield* DateTime.now;
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make(`event:self-switch:end:${scenario}`),
              type: "run.updated",
              threadId: id,
              runId: running.id,
              occurredAt: now,
              payload: { ...running, status: "completed", startedAt: now, completedAt: now },
            },
            ...before.runs
              .slice(1)
              .filter(() => scenario === "held")
              .map((run) => ({
                id: EventId.make(`event:hold:${run.id}`),
                type: "run.updated" as const,
                threadId: id,
                runId: run.id,
                occurredAt: now,
                payload: { ...run, queueHeld: true },
              })),
          ],
        });
        yield* orchestrator.resumeQueuedRuns;
        yield* orchestrator.resumeQueuedRuns;
        const after = yield* threads.getThreadProjection(id);
        expect(after.thread).toMatchObject({
          modelSelection: scenario === "cancelled" ? active : pending,
          ...funding,
        });
        expect(after.thread.pendingModelSelection).toBeUndefined();
        if (scenario !== "queued" && scenario !== "held") {
          expect(after.runs).toHaveLength(1);
          return;
        }
        expect(after.runs).toHaveLength(3);
        if (scenario === "held") {
          expect(after.runs.slice(1).every((run) => run.queueHeld && run.status === "queued")).toBe(
            true,
          );
          return;
        }
        expect(after.runs[1]).toMatchObject({
          userMessageId: `message:self-switch:${scenario}:first`,
          modelSelection: pending,
        });
        expect(after.runs[1]?.status).not.toBe("queued");
        expect(after.runs[2]?.status).toBe("queued");
      }),
  );

  it.effect("sets auto-settle, sends a queued message now and snoozes until a window resets", () =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagement.ThreadManagementService;
      const sink = yield* EventSink.EventSinkV2;
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:ui-parity"),
        projectId: ProjectId.make("project:ui-parity"),
        threadId,
        title: "UI parity",
        modelSelection: { instanceId, model: "test" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });

      // Auto-settle: each menu choice, and the read names it.
      for (const choice of ["when_done", "never", "settings"] as const) {
        expect(succeeded(yield* call("t3_thread_configure", { autoSettle: choice }))).toBe("ok");
        const read = resultOf(yield* call("t3_thread_configure", {}));
        expect(read.value.autoSettle).toBe(choice);
      }
      const projected = (yield* threads.getThreadProjection(threadId)).thread;
      expect(projected.autoSettleDisabledAt ?? null).toBeNull();
      expect(projected.autoSettleAlwaysAt ?? null).toBeNull();

      // Send now: a stopped thread keeps its messages queued until someone starts one.
      const send = (id: string, extra: object = {}) =>
        threads
          .dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`dispatch:${id}`),
            messageId: MessageId.make(id),
            threadId,
            text: id,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
            ...extra,
          })
          .pipe(
            Effect.andThen(threads.getThreadProjection(threadId)),
            Effect.map((projection) =>
              projection.runs.find((run) => run.userMessageId === MessageId.make(id))!,
            ),
          );
      const first = yield* send("first");
      const agentQueue = {
        createdBy: "agent",
        creationSource: "mcp",
        dispatchMode: { type: "queue_after_active" },
      } as const;
      const compaction = yield* send("compaction", agentQueue);
      const compacting = yield* send("compacting", {
        ...agentQueue,
        afterCompactionMessageId: compaction.userMessageId,
      });
      const queued = yield* send("queued");
      // The turn ends with the queue paused, as after Stop, so nothing starts it on its own.
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: "event:ui-parity-first-done" as never,
            type: "run.updated",
            threadId,
            runId: first.id,
            occurredAt: now,
            payload: { ...first, status: "cancelled", startedAt: now, completedAt: now },
          },
          ...[compaction, compacting, queued].map((run) => ({
            id: `event:ui-parity-hold-${run.id}` as never,
            type: "run.updated" as const,
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, queueHeld: true },
          })),
        ],
      });
      const page = yield* threads.getThreadRecords(threadId, ["runs"], {
        runStatuses: ["queued"],
        pendingDeliveryPage: { fromOrdinal: queued.ordinal, limit: 1 },
      });
      expect(page.runs.map((run) => run.id)).toEqual([queued.id]);
      const pending = resultOf(yield* call("t3_queue", { action: "pending" }));
      expect(pending.isError).toBe(false);
      expect(pending.value).toMatchObject({
        threadId,
        pending: [compaction, compacting, queued].map((run) => ({
          messageId: run.userMessageId,
          runId: run.id,
          state: "held",
          lane: "queue",
        })),
        nextCursor: null,
      });
      expect(pending.value.pending).not.toContainEqual(
        expect.objectContaining({ text: expect.anything() }),
      );
      const receipt = (messageId: string) =>
        call(
          "t3_queue",
          { action: "receipt", messageId },
          { ...scope, requestNamespace: "client:reconnected" },
        ).pipe(Effect.map(resultOf));
      expect((yield* receipt("first")).value).toEqual({
        threadId,
        messageId: "first",
        attachment: "attached",
        receivingRunId: first.id,
        runStatus: "cancelled",
        providerDelivery: "unknown",
        acknowledgement: "unknown",
      });
      expect((yield* receipt("compacting")).value).toEqual({
        threadId,
        messageId: "compacting",
        attachment: "pending",
        providerDelivery: "unknown",
        acknowledgement: "unknown",
      });
      expect((yield* receipt("missing")).value).toMatchObject({ attachment: "unknown" });
      // A completion can be refused before the recipient has any message or run.
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:binding-hold"),
            type: "turn-item.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: TurnItemId.make("delegated-completion-held:missing"),
              threadId,
              runId: null,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 0,
              status: "failed",
              type: "error",
              title: "Delegated completion held",
              failure: makeProviderFailure({
                message: "private details",
                class: "validation_error",
              }),
              startedAt: now,
              completedAt: now,
              updatedAt: now,
            },
          },
        ],
      });
      expect((yield* receipt("missing")).value).toEqual({
        threadId,
        messageId: "missing",
        attachment: "unknown",
        bindingHoldRecordedAt: DateTime.formatIso(now),
        providerDelivery: "unknown",
        acknowledgement: "unknown",
      });
      // A start the orchestrator accepts but a hold keeps queued says so, with the reason.
      const held = resultOf(
        yield* call("t3_queue", { action: "start", queuedRunId: compacting.id }),
      );
      expect(held.isError).toBe(false);
      expect(held.value).toMatchObject({
        queuedRunId: compacting.id,
        status: "queued",
        startOutcome: { state: "held", reason: expect.stringContaining("compaction") },
      });
      // That start released the paused queue and started the compaction. Stop both, so the cancel
      // starts nothing.
      const { runs } = yield* threads.getThreadProjection(threadId);
      const started = runs.find((run) => run.id === compaction.id)!;
      expect(started.status).toBe("starting");
      const waiting = runs.filter((run) => run.status === "queued");
      yield* sink.write({
        events: [
          ...waiting.map((run) => ({
            id: `event:ui-parity-hold-again-${run.id}` as never,
            type: "run.updated" as const,
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, queueHeld: true },
          })),
          {
            id: "event:ui-parity-compaction-stopped" as never,
            type: "run.updated",
            threadId,
            runId: compaction.id,
            occurredAt: now,
            payload: { ...started, status: "cancelled", completedAt: now },
          },
        ],
      });
      expect(
        succeeded(yield* call("t3_queue", { action: "cancel", queuedRunId: compacting.id })),
      ).toBe("ok");
      expect(queued.status).toBe("queued");
      // The receipt waits for the provider to confirm, which this test never does.
      const starting = yield* Effect.forkChild(
        call("t3_queue", { action: "start", queuedRunId: queued.id }),
      );
      // Step past START_WAIT_MS whenever the receipt's timers register.
      for (let second = 0; second < 20; second++) {
        yield* Effect.yieldNow;
        yield* TestClock.adjust("1 second");
      }
      expect(resultOf(yield* Fiber.join(starting)).value).toMatchObject({
        queuedRunId: queued.id,
        status: "starting",
        startOutcome: { state: "still-starting" },
      });
      const startedQueued = (yield* threads.getThreadProjection(threadId)).runs.find(
        (run) => run.id === queued.id,
      );
      expect(startedQueued?.status).toBe("starting");

      // Snooze until a window resets: the window reaches the shared resolver.
      for (const resetWindow of ["5h", "7d", undefined] as const) {
        const snoozed = resultOf(
          yield* call("t3_thread_organize", {
            action: "snooze_until_reset",
            ...(resetWindow ? { resetWindow } : {}),
          }),
        );
        expect(snoozed.value.snoozedUntil).toBe(resetsAt);
      }
      expect(resetWindows).toEqual(["5h", "7d", undefined]);
      const misplaced = resultOf(
        yield* call("t3_thread_organize", {
          action: "snooze",
          snoozedUntil: resetsAt,
          resetWindow: "5h",
        }),
      );
      expect(misplaced.isError).toBe(true);
      expect(misplaced.value.message).toContain("resetWindow");

      // A promoted steer has a synthetic completion at dispatch. Only a later
      // receipt can confirm provider delivery, even on a completed run.
      const original = (yield* threads.getThreadProjection(threadId)).turnItems.find(
        (item) => item.type === "user_message" && item.messageId === first.userMessageId,
      );
      if (original?.type !== "user_message") throw new Error("Missing start item");
      for (const late of [false, true]) {
        const completedAt = late ? DateTime.add(now, { seconds: 1 }) : now;
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:steer-" + late),
              type: "turn-item.updated",
              threadId,
              runId: first.id,
              occurredAt: completedAt,
              payload: {
                ...original,
                inputIntent: "promoted_queued_to_steer",
                status: "completed",
                startedAt: now,
                completedAt,
                updatedAt: completedAt,
              },
            },
          ],
        });
        expect((yield* receipt("first")).value).toMatchObject({
          providerDelivery: late ? "confirmed" : "unknown",
          acknowledgement: "unknown",
          runStatus: "cancelled",
        });
      }
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:unconfirmed"),
            type: "run.updated",
            threadId,
            runId: first.id,
            occurredAt: now,
            payload: { ...first, deliveryUncertain: true },
          },
        ],
      });
      expect((yield* receipt("first")).value).toEqual({
        threadId,
        messageId: "first",
        attachment: "uncertain",
        providerDelivery: "unknown",
        acknowledgement: "unknown",
      });
    }),
  );

  it.effect("names who a queued message is from, and never the user once an agent edited it", () =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagement.ThreadManagementService;
      const threadId = ThreadId.make("thread:queue-origin");
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:queue-origin"),
        projectId: ProjectId.make("project:ui-parity"),
        threadId,
        title: "Queue origin",
        modelSelection: { instanceId, model: "test" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const person = { createdBy: "user", creationSource: "web" } as const;
      const agent = { createdBy: "agent", creationSource: "mcp" } as const;
      const senderThreadId = ThreadId.make("thread:sender");
      const scheduledTaskId = ScheduledTaskId.make("task:nightly");
      const linkedSender = {
        environmentId: EnvironmentId.make("environment:linked"),
        threadId: ThreadId.make("thread:linked-sender"),
        title: "Linked sender",
      };
      for (const [id, sender] of [
        ["running", person],
        ["person", person],
        ["agent", { ...agent, senderThreadId }],
        ["schedule", { createdBy: "user", creationSource: "server", scheduledTaskId }],
        ["linked", { ...agent, linkedSender }],
        // The server stores an agent's answer to a question as the user's.
        ["answer", { createdBy: "user", creationSource: "server" }],
      ] as const)
        yield* threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`dispatch:origin-${id}`),
          messageId: MessageId.make(`origin-${id}`),
          threadId,
          text: "Same words",
          attachments: [],
          dispatchMode: { type: id === "running" ? "start_immediately" : "queue_after_active" },
          ...sender,
        });
      const { runs } = yield* threads.getThreadProjection(threadId);
      const run = runs.find((run) => run.userMessageId === "origin-person")!;
      const listed = resultOf(yield* call("t3_queue", { threadId, action: "list" }));
      expect(listed.value.items.map((item: { origin: string }) => item.origin).toSorted()).toEqual([
        "agent",
        "forwarded",
        "scheduled_task",
        "unknown",
        "user",
      ]);
      expect(listed.value.items).toContainEqual(expect.objectContaining({ senderThreadId }));
      expect(listed.value.items).toContainEqual(expect.objectContaining({ scheduledTaskId }));
      expect(JSON.stringify(listed.value)).not.toContain(linkedSender.threadId);

      const read = () =>
        call("t3_queue", { threadId, action: "read", queuedRunId: run.id }).pipe(
          Effect.map((result) => resultOf(result).value),
        );
      const requestedAt = DateTime.formatIso(run.requestedAt);
      expect(yield* read()).toMatchObject({ text: "Same words", origin: "user", requestedAt });
      yield* call("t3_queue", {
        threadId,
        action: "edit",
        queuedRunId: run.id,
        text: "An agent's words",
      });
      expect(yield* read()).toMatchObject({
        text: "An agent's words",
        origin: "unknown",
        requestedAt,
      });
      // In a shared prompt the edited text gets no header that names the user as its sender.
      const { messages } = yield* threads.getThreadProjection(threadId);
      const edited = messages.find((message) => message.id === run.userMessageId)!;
      expect(batchItemText(edited)).toBe("An agent's words");
    }),
  );

  it.effect("sets each compaction limit on its own, and shows where its value comes from", () =>
    Effect.gen(function* () {
      const configure = (compactionLimits: unknown) =>
        call("t3_thread_configure", { compactionLimits }).pipe(Effect.map(succeeded));
      const read = () =>
        call("t3_thread_configure", {}).pipe(
          Effect.map((result) => resultOf(result).value.compactionLimits),
        );
      const reminderDefault = { effective: 120_000, source: "default" };
      const off = { effective: "off", source: "default" };
      expect(yield* read()).toEqual({
        reminder: reminderDefault,
        autoCompact: off,
        provider: off,
        providerCompactsFirst: false,
      });

      expect(yield* configure({ autoCompact: 300_000, provider: 250_000 })).toBe("ok");
      expect(yield* configure({ reminder: "off" })).toBe("ok");
      expect(yield* read()).toEqual({
        reminder: { saved: "off", effective: "off", source: "thread" },
        autoCompact: { saved: 300_000, effective: 300_000, source: "thread" },
        provider: { saved: 250_000, effective: 250_000, source: "thread" },
        providerCompactsFirst: true,
      });

      expect(yield* configure({ reminder: 150_000 })).toBe("ok");
      expect(yield* configure({ autoCompact: null, provider: null })).toBe("ok");
      expect(yield* read()).toEqual({
        reminder: { saved: 150_000, effective: 150_000, source: "thread" },
        autoCompact: off,
        provider: off,
        providerCompactsFirst: false,
      });
      expect(yield* configure({ reminder: null })).toBe("ok");
      expect(yield* read()).toMatchObject({ reminder: reminderDefault });
    }),
  );

  it.effect("sets the Priority mark under its new and older name", () =>
    Effect.gen(function* () {
      const marked = () =>
        call("t3_thread_configure", {}).pipe(
          Effect.map((result) => resultOf(result).value.priority),
        );
      expect(yield* marked()).toBe(false);
      for (const [name, value] of [
        ["priority", true],
        ["coordinator", false],
        ["coordinator", true],
        ["priority", false],
      ] as const) {
        expect(succeeded(yield* call("t3_thread_configure", { [name]: value }))).toBe("ok");
        expect(yield* marked()).toBe(value);
      }
      const refused = yield* call("t3_thread_configure", {
        priority: true,
        coordinator: false,
      }).pipe(Effect.flip);
      expect(refused.message).toContain("Pass only `priority`.");
      expect(yield* marked()).toBe(false);
    }),
  );

  it.effect("saves subscriptions on the listener and reads them back from both sides", () =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagement.ThreadManagementService;
      const source = ThreadId.make("thread:review-source");
      const reviewer = ThreadId.make("thread:review-listener");
      for (const id of [source, reviewer])
        yield* threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create:" + id),
          projectId: ProjectId.make("project:ui-parity"),
          threadId: id,
          title: id,
          modelSelection: { instanceId, model: "test" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });
      const configure = (id: ThreadId, changes: Record<string, unknown> = {}) =>
        call("t3_thread_configure", { threadId: id, ...changes }).pipe(Effect.map(resultOf));
      expect(
        (yield* configure(reviewer, {
          subscribeTo: [{ threadId: source }],
          subscriptionDeliverWithinMinutes: 60,
        })).isError,
      ).toBe(false);
      expect((yield* configure(reviewer)).value).toMatchObject({
        subscribeTo: [{ threadId: source }],
        subscriptionDeliverWithinMinutes: 60,
        reportTo: null,
      });
      expect((yield* configure(source)).value).toMatchObject({
        subscribers: [reviewer],
        reportTo: null,
      });
      expect(yield* configure(source, { subscribers: [] }).pipe(Effect.flip)).toMatchObject({
        code: -32602,
      });
      expect((yield* configure(source)).value.subscribers).toHaveLength(1);
      expect(
        (yield* configure(reviewer, { subscribeTo: [], subscriptionDeliverWithinMinutes: null }))
          .isError,
      ).toBe(false);
      expect((yield* configure(source)).value.subscribers).toEqual([]);
    }),
  );

  it.effect("switches accounts at once and leaves compact-then-move to the stall action", () =>
    Effect.gen(function* () {
      const accountThreadId = ThreadId.make("thread:ui-parity-account");
      yield* (yield* ThreadManagement.ThreadManagementService).dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:ui-parity-account"),
        projectId: ProjectId.make("project:ui-parity"),
        threadId: accountThreadId,
        title: "Account switch",
        modelSelection: { instanceId, model: "test" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const switched = resultOf(
        yield* call("t3_thread_configure", {
          threadId: accountThreadId,
          account: "spare@example.com",
          // Older linked environments still send this.
          dropThinking: true,
        }),
      );
      expect(switched.isError).toBe(false);
      expect(switched.value).not.toHaveProperty("accountMove");
      expect(switched.value.accountWarning).toContain("Run the tests");
      expect(accountCalls).toEqual([{ method: "set", account: "spare@example.com" }]);
    }),
  );

  it.effect("marks a thread for the user without touching its auto-settle choice", () =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagement.ThreadManagementService;
      const markedId = ThreadId.make("thread:needs-attention");
      const base = { threadId: markedId };
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:needs-attention"),
        projectId: ProjectId.make("project:ui-parity"),
        threadId: markedId,
        title: "Needs attention",
        modelSelection: { instanceId, model: "test" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const configure = (args: Record<string, unknown>) =>
        call("t3_thread_configure", { ...base, ...args }).pipe(
          Effect.tap((result) => Effect.sync(() => expect(succeeded(result)).toBe("ok"))),
          Effect.andThen(TestClock.adjust("1 minute")),
        );
      const read = call("t3_thread_configure", base).pipe(
        Effect.map((result) => resultOf(result).value),
      );
      const stored = threads
        .getThreadProjection(markedId)
        .pipe(Effect.map((projection) => projection.thread));
      const settle = (id: string) =>
        threads.dispatch({ type: "thread.settle", commandId: CommandId.make(id), ...base });

      // A mark brings a settled thread back. The choice it was given before stays.
      yield* configure({ autoSettle: "when_done" });
      yield* settle("settle:before-mark");
      yield* configure({ needsAttention: "Sign in to the bank" });
      const marked = yield* stored;
      expect(marked).toMatchObject({ settledOverride: null, settledAt: null });
      expect(marked.needsAttention?.reason).toBe("Sign in to the bank");
      expect((yield* threads.getThreadShell(markedId))?.needsAttention).toEqual(
        marked.needsAttention,
      );
      expect(yield* read).toMatchObject({
        autoSettle: "when_done",
        needsAttention: marked.needsAttention,
      });

      // A new reason is the same mark, so clients don't notify again.
      yield* configure({ needsAttention: "Approve the transfer" });
      expect((yield* stored).needsAttention).toEqual({
        reason: "Approve the transfer",
        at: marked.needsAttention!.at,
      });
      // A deadline is stored in UTC and read back; a plain reason clears it.
      yield* configure({
        needsAttention: { reason: "Approve today", deadline: "2026-12-25T12:00:00-05:00" },
      });
      const due = {
        reason: "Approve today",
        at: marked.needsAttention!.at,
        deadline: "2026-12-25T17:00:00.000Z",
      };
      expect((yield* threads.getThreadShell(markedId))?.needsAttention).toEqual(due);
      expect((yield* read).needsAttention).toEqual(due);
      yield* configure({ needsAttention: "Approve the transfer" });
      expect((yield* stored).needsAttention).not.toHaveProperty("deadline");
      yield* configure({ needsAttention: null });
      expect((yield* threads.getThreadShell(markedId))?.needsAttention).toBeUndefined();
      expect((yield* read).autoSettle).toBe("when_done");

      // A new mark also wakes a snoozed thread.
      yield* threads.dispatch({
        type: "thread.snooze",
        commandId: CommandId.make("snooze:before-mark"),
        ...base,
        snoozedUntil: DateTime.formatIso(DateTime.add(yield* DateTime.now, { days: 1 })),
      });
      expect((yield* stored).snoozedUntil).not.toBeNull();
      yield* configure({ needsAttention: "Approve the transfer" });
      expect(yield* stored).toMatchObject({ snoozedUntil: null, snoozedAt: null });
      yield* configure({ needsAttention: null });

      // One call can change both. Later, a choice or a settle on its own ends the mark.
      yield* configure({ autoSettle: "never", needsAttention: "Pick a plan" });
      const both = yield* stored;
      expect(both.needsAttention?.reason).toBe("Pick a plan");
      expect(both.needsAttention?.at).not.toBe(marked.needsAttention!.at);
      expect(both.autoSettleDisabledAt).not.toBeNull();
      yield* configure({ autoSettle: "settings" });
      expect((yield* stored).needsAttention).toBeNull();
      yield* configure({ needsAttention: "Pick a plan" });
      yield* settle("settle:after-mark");
      expect(yield* stored).toMatchObject({ needsAttention: null, settledOverride: "settled" });
    }),
  );
});
