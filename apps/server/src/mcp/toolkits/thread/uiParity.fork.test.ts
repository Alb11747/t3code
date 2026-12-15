import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  type UsageWindowKey,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Context from "effect/Context";
import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import { McpSchema, McpServer } from "effect/ai";

import { CodexProviderCapabilitiesV2 } from "../../../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as CommandReceiptStore from "../../../orchestration-v2/CommandReceiptStore.ts";
import * as EventSink from "../../../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../../../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadSearch from "../../../orchestration-v2/ThreadSearch.ts";
import * as ProviderReplayHarness from "../../../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../../../persistence/Sqlite.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.fork.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as PeerLinks from "../../../peer/PeerLinks.ts";
import {
  descriptorOf,
  layerLinkingEnvironment,
  linkTo,
  servePeer,
} from "../../../peer/PeerLinks.testkit.ts";
import { ThreadToolkit } from "./tools.ts";

// Fork: the thread menu's auto-settle, the queue's Send now and per-window usage-reset snoozes,
// driven through the real thread tools against a real orchestrator.

const instanceId = ProviderInstanceId.make("codex");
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
        ProviderAdapterRegistry.layerFromAdapters([
          {
            instanceId,
            driver: ProviderDriverKind.make("codex"),
            getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
            planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
            openSession: () => Effect.die("No provider process needed for these commands"),
          } as ProviderAdapter.ProviderAdapterV2["Service"],
        ]),
        { databaseLayer: layerDatabase, runEffectWorker: false },
      ),
      ServerSettings.layerTest(),
    ),
  ),
);
const resetWindows: Array<UsageWindowKey | undefined> = [];
const accountCalls: Array<{ readonly method: "set" | "move"; readonly account: unknown }> = [];
const layerTools = McpHttpServer.layerThreadToolkit.pipe(
  Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
  Layer.provide(NodeCrypto.layer),
  Layer.provide(
    Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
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
      usageResetAt: (_threadId, window) =>
        Effect.sync(() => {
          resetWindows.push(window);
          return { resetsAt };
        }),
    }),
  ),
);
const layerTest = layerTools.pipe(
  Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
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
const call = (name: string, args: Record<string, unknown>, caller = scope) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((server) => server.callTool({ name, arguments: { threadId, ...args } })),
    Effect.provideService(McpInvocationContext.McpInvocationContext, caller),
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

it("defaults queue replies from older peers to unknown provenance", () => {
  const decode = Schema.decodeUnknownSync(ThreadToolkit.tools.t3_queue.successSchema);
  const item = { queuedRunId: "run:old", text: "Same request", truncated: false };
  const expected = {
    ...item,
    origin: "unknown",
    isDirectUser: false,
    requestedAt: null,
    createdBy: null,
    creationSource: null,
  };
  expect(decode(item)).toEqual(expected);
  expect(decode({ items: [item], nextCursor: null })).toEqual({
    items: [expected],
    nextCursor: null,
  });
});

it.layer(layerTest)("thread tools match the thread menu and queue", (it) => {
  it.effect(
    "queue-provenance: local and linked reads preserve authorship within caller limits",
    () =>
      Effect.gen(function* () {
        const threads = yield* ThreadManagement.ThreadManagementService;
        const sink = yield* EventSink.EventSinkV2;
        const projectId = ProjectId.make("project:queue");
        const target = ThreadId.make("thread:queue");
        const senderThreadId = ThreadId.make("thread:sender");
        const linkedSender = {
          environmentId: EnvironmentId.make("other-environment"),
          threadId: ThreadId.make("other-thread"),
          title: "Private title",
        };
        const scheduledTaskId = ScheduledTaskId.make("task:queue");
        const user = { createdBy: "user", creationSource: "mobile" } as const;
        const agent = { createdBy: "agent", creationSource: "mcp" } as const;
        const send = (
          id: string,
          source: Pick<
            ThreadManagement.ThreadManagementSendInput,
            "createdBy" | "creationSource" | "senderThreadId" | "scheduledTaskId" | "linkedSender"
          >,
          destination = target,
        ) =>
          threads.sendToThread({
            projectId,
            threadId: destination,
            commandId: CommandId.make(`command:${id}`),
            messageId: MessageId.make(`message:${id}`),
            text: "Same request",
            attachments: [],
            mode: "queue",
            ...source,
          });
        for (const id of [target, senderThreadId]) {
          yield* threads.dispatch({
            type: "thread.create",
            commandId: CommandId.make(`create:${id}`),
            projectId,
            threadId: id,
            title: id,
            modelSelection: { instanceId, model: "test" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            ...user,
          });
          yield* send(`active:${id}`, user, id);
        }
        const direct = yield* send("person", user);
        const local = yield* send("local", { ...agent, senderThreadId });
        const forwarded = yield* send("forwarded", { ...agent, linkedSender });
        const scheduled = yield* send("scheduled", { ...user, scheduledTaskId });
        const legacy = yield* send("legacy", user);
        const { isDirectUser: _stamp, ...beforeUpgrade } = legacy.message;
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:legacy"),
              type: "message.updated",
              threadId: target,
              runId: legacy.run.id,
              occurredAt: yield* DateTime.now,
              payload: beforeUpgrade,
            },
          ],
        });
        const queue = (args: Record<string, unknown>, caller = scope) =>
          call("t3_queue", { threadId: target, ...args }, caller);
        const limited = {
          ...scope,
          client: { sessionId: "reader", label: "Reader", access: "read-only" as const },
        };
        const remote = descriptorOf("environment:target", "Target");
        const peer = yield* servePeer(
          remote,
          layerTools.pipe(
            Layer.provide(Layer.succeed(ThreadManagement.ThreadManagementService, threads)),
            Layer.provide(ServerSettings.layerTest()),
          ),
        );
        const linking = yield* PeerForwarding.layer.pipe(
          Layer.provideMerge(layerLinkingEnvironment(descriptorOf(scope.environmentId, "Reader"))),
          Layer.provide(Layer.succeed(ThreadManagement.ThreadManagementService, threads)),
          Layer.build,
        );
        yield* linkTo(Context.get(linking, PeerLinks.PeerLinks), peer, "full-access");
        const forwarding = Context.get(linking, PeerForwarding.PeerForwarding);
        const cappedThread: McpInvocationContext.McpInvocationScope = {
          ...scope,
          client: undefined,
          thread: {
            threadId: senderThreadId,
            providerSessionId: "test",
            providerInstanceId: instanceId,
          },
          runtimeModeCeiling: "auto",
        };
        const entry = ({ run, message }: typeof direct, origin: string, edited = false) => ({
          queuedRunId: run.id,
          requestedAt: DateTime.formatIso(run.requestedAt),
          text: edited ? "Edited" : message.text,
          truncated: false,
          createdBy: message.createdBy,
          creationSource: message.creationSource,
          origin,
          isDirectUser: origin === "user",
        });
        const expected = (full: boolean, edited: boolean) => [
          entry(direct, edited ? "unknown" : "user", edited),
          { ...entry(local, "agent", edited), ...(full ? { senderThreadId } : {}) },
          {
            ...entry(forwarded, "forwarded", edited),
            ...(full
              ? {
                  linkedSender: {
                    environmentId: linkedSender.environmentId,
                    threadId: linkedSender.threadId,
                  },
                }
              : {}),
          },
          { ...entry(scheduled, "scheduled_task"), ...(full ? { scheduledTaskId } : {}) },
          entry(legacy, "unknown"),
        ];
        for (const edited of [false, true]) {
          if (edited) {
            for (const { run } of [direct, local, forwarded]) {
              // The direct edit shares the request's tick. Later edits must keep the request time.
              if (run.id === local.run.id) yield* TestClock.adjust("1 second");
              expect(
                succeeded(yield* queue({ action: "edit", queuedRunId: run.id, text: "Edited" })),
              ).toBe("ok");
            }
          }
          for (const caller of [scope, limited, cappedThread]) {
            const items = expected(caller === scope, edited);
            expect((yield* queue({ action: "list" }, caller)).structuredContent).toEqual({
              items,
              nextCursor: null,
            });
            for (const item of items) {
              expect(
                (yield* queue({ action: "read", queuedRunId: item.queuedRunId }, caller))
                  .structuredContent,
              ).toEqual(item);
            }
            const linked = (queuedRunId?: typeof direct.run.id, destination = target) =>
              forwarding.call(caller, ThreadToolkit.tools.t3_queue, remote.environmentId, {
                environmentId: remote.environmentId,
                threadId: destination,
                action: queuedRunId === undefined ? "list" : "read",
                ...(queuedRunId === undefined ? {} : { queuedRunId }),
              });
            expect(yield* linked()).toEqual({ items, nextCursor: null });
            for (const item of items) {
              expect(yield* linked(item.queuedRunId)).toEqual(item);
            }
            expect(yield* linked(direct.run.id, senderThreadId).pipe(Effect.flip)).toMatchObject({
              code: "invalid_request",
              message: "The queued message was not found.",
            });
            const wrongThread = yield* queue(
              { action: "read", threadId: senderThreadId, queuedRunId: direct.run.id },
              caller,
            );
            expect(resultOf(wrongThread)).toMatchObject({
              isError: true,
              value: { code: "invalid_request", message: "The queued message was not found." },
            });
          }
        }
      }).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest)),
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
      const compacting = yield* send("compacting", {
        createdBy: "agent",
        creationSource: "mcp",
        dispatchMode: { type: "queue_after_active" },
        afterCompactionMessageId: first.userMessageId,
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
            payload: { ...first, status: "completed", startedAt: now, completedAt: now },
          },
          ...[compacting, queued].map((run) => ({
            id: `event:ui-parity-hold-${run.id}` as never,
            type: "run.updated" as const,
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, queueHeld: true },
          })),
        ],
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
      // That start released the paused queue; pause it again so the cancel starts nothing.
      const released = (yield* threads.getThreadProjection(threadId)).runs.find(
        (run) => run.id === queued.id,
      )!;
      yield* sink.write({
        events: [
          {
            id: "event:ui-parity-hold-again" as never,
            type: "run.updated",
            threadId,
            runId: queued.id,
            occurredAt: now,
            payload: { ...released, queueHeld: true },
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
      const started = (yield* threads.getThreadProjection(threadId)).runs.find(
        (run) => run.id === queued.id,
      );
      expect(started?.status).toBe("starting");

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
          dropThinking: true,
        }),
      );
      expect(switched.isError).toBe(false);
      expect(switched.value).not.toHaveProperty("accountMove");
      expect(accountCalls).toEqual([{ method: "set", account: "spare@example.com" }]);
    }),
  );
});
