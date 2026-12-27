import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { CompactionLimits } from "@t3tools/contracts/compactionLimits.fork";
import { launchPeer } from "./launchPeer.fork.testkit.ts";
import type { McpInvocationScope } from "./McpInvocationContext.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ScheduledTaskId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestratorMcpFailure,
  OrchestratorMcpListScheduledTasksInput,
} from "@t3tools/contracts/orchestratorMcp";
import type { ScheduledTaskUpsertInput } from "@t3tools/contracts/scheduledTask";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { ThreadAccountError } from "@t3tools/contracts/threadAccount.fork";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as LegacyV1ThreadImporter from "../orchestration-v2/legacy/LegacyV1ThreadImporter.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ThreadAccountService from "../usage/ThreadAccountService.fork.ts";
import { idleThreadProjection, liveThreadShell } from "./McpToolAccess.testkit.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";
import * as McpSchema from "effect/ai/McpSchema";
import type { ProviderResolutionFixtures } from "./OrchestratorMcpService.test.ts";
import { layerTest as layerRuntime } from "../orchestration-v2/ThreadStop.fork.testkit.ts";
import { completedDelegatedTask } from "./McpToolAccess.testkit.ts";
import * as OrchestratorToolkitTestkit from "./OrchestratorMcpToolkit.fork.testkit.ts";
function layerDelegation(
  operations: Partial<ThreadManagementService.ThreadManagementService["Service"]>,
) {
  return Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.map(ThreadManagementService.ThreadManagementService, (original) => ({
      ...original,
      ...operations,
    })),
  ).pipe(Layer.provide(layerRuntime));
}
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
export function runForkScheduleList<E>({
  task,
  supervisedClient,
  projectId,
  service,
}: {
  task: (overrides: Partial<ScheduledTask>) => ScheduledTask;
  supervisedClient: McpInvocationScope;
  projectId: ProjectId;
  service: (
    tasks: readonly ScheduledTask[],
    boundThread: null,
    upserted: Ref.Ref<number>,
  ) => Layer.Layer<OrchestratorMcpService.OrchestratorMcpService, E>;
}) {
  it.effect("resolves a task ID prefix only when unique within the requested project", () =>
    Effect.gen(function* () {
      const upserted = yield* Ref.make(0);

      const second = task({ id: ScheduledTaskId.make("scheduled-task:abcdef12a") });
      const elsewhere = task({
        id: ScheduledTaskId.make("scheduled-task:abcdef12b"),
        projectId: ProjectId.make("project:elsewhere"),
      });
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService.pipe(
        Effect.provide(service([second, elsewhere], null, upserted)),
      );
      const ids = (input: OrchestratorMcpListScheduledTasksInput) =>
        mcp
          .listScheduledTasks(supervisedClient, input)
          .pipe(Effect.map(({ tasks }) => tasks.map((summary) => summary.scheduledTaskId)));

      assert.deepEqual(yield* ids({ scheduledTaskId: ScheduledTaskId.make("abcdef12a") }), [
        second.id,
      ]);

      const sharedPrefix = ScheduledTaskId.make("abcdef12");
      assert.equal(
        (yield* ids({ scheduledTaskId: sharedPrefix }).pipe(Effect.flip)).code,
        "invalid_request",
      );
      assert.deepEqual(yield* ids({ projectId, scheduledTaskId: sharedPrefix }), [second.id]);
    }),
  );
  it.effect("returns the fixed-time zone to agents listing scheduled tasks", () =>
    Effect.gen(function* () {
      const upserted = yield* Ref.make(0);
      const schedule = { type: "fixed_time", timeOfDay: "04:00", timeZone: "UTC" } as const;
      const listed = yield* OrchestratorMcpService.OrchestratorMcpService.pipe(
        Effect.flatMap((mcp) => mcp.listScheduledTasks(supervisedClient, { projectId })),
        Effect.provide(service([task({ schedule, webhook: undefined })], null, upserted)),
      );
      assert.deepEqual(listed.tasks[0]?.schedule, schedule);
    }),
  );
}

export function runForkScheduleEdits<E>({
  projectId,
  existing,
  client,
  scope,
  masterRepository,
  schedule,
  providerSnapshot,
  service,
}: {
  projectId: ProjectId;
  existing: ScheduledTask;
  client: McpInvocationScope;
  scope: McpInvocationScope;
  masterRepository: Partial<GitVcsDriver.GitVcsDriver["Service"]>;
  schedule: { type: "interval"; everyMs: number };
  providerSnapshot: (input: {
    instanceId: ProviderInstanceId;
    driver: ProviderDriverKind;
    model: string;
  }) => ServerProvider;
  service: (
    git: Partial<GitVcsDriver.GitVcsDriver["Service"]>,
    saved: Ref.Ref<ReadonlyArray<ScheduledTask["workspaceStrategy"]>>,
    task: ScheduledTask,
    inputs: Ref.Ref<ReadonlyArray<ScheduledTaskUpsertInput>>,
    defaults?: {
      project: ScheduledTask["modelSelection"] | null;
      agentsCanAllowCodexCredits?: boolean;
    },
    providers?: readonly ServerProvider[],
  ) => Layer.Layer<OrchestratorMcpService.OrchestratorMcpService, E>;
}) {
  it.effect("saves a family alias as its concrete model and follows it by default", () =>
    Effect.gen(function* () {
      const inputs = yield* Ref.make<ReadonlyArray<ScheduledTaskUpsertInput>>([]);
      const instanceId = existing.modelSelection.instanceId;
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService.pipe(
        Effect.provide(
          service(
            masterRepository,
            yield* Ref.make<ReadonlyArray<ScheduledTask["workspaceStrategy"]>>([]),
            existing,
            inputs,
            { project: null },
            [
              providerSnapshot({
                instanceId,
                driver: ProviderDriverKind.make("codex"),
                model: "gpt-6.2-sol",
              }),
            ],
          ),
        ),
      );
      const request = {
        projectId,
        prompt: "Check the build",
        schedule,
        modelSelection: { model: "gpt-sol" },
      };
      yield* mcp.scheduleTask(scope, request);
      const pinnedRequest = {
        ...request,
        clientRequestId: "pin-family-version",
        followLatestModel: false,
      };
      const [created, replay] = yield* Effect.all(
        [mcp.scheduleTask(scope, pinnedRequest), mcp.scheduleTask(scope, pinnedRequest)],
        { concurrency: 2 },
      );
      assert.equal(replay.scheduledTaskId, created.scheduledTaskId);
      assert.deepEqual(replay.modelSelection, created.modelSelection);
      assert.deepEqual(
        (yield* Ref.get(inputs)).map(({ modelSelection, followLatestModel, threadId }) => ({
          modelSelection,
          followLatestModel,
          threadId,
        })),
        [true, false].map((followLatestModel) => ({
          modelSelection: { instanceId, model: "gpt-6.2-sol" },
          followLatestModel,
          threadId: null,
        })),
      );
      const error = yield* mcp
        .scheduleTask(scope, { ...request, bindToCurrentThread: true })
        .pipe(Effect.flip);
      assert.equal(error.code, "invalid_request");
      const fromClient = yield* mcp.scheduleTask(client, request);
      assert.deepEqual(fromClient.modelSelection, { instanceId, model: "gpt-6.2-sol" });
    }),
  );

  it.effect("a task takes Codex funding only for its own new threads and within permission", () =>
    Effect.gen(function* () {
      const inputs = yield* Ref.make<ReadonlyArray<ScheduledTaskUpsertInput>>([]);
      const mcpFor = (task: ScheduledTask, agentsCanAllowCodexCredits: boolean) =>
        Effect.gen(function* () {
          const strategies = yield* Ref.make<ReadonlyArray<ScheduledTask["workspaceStrategy"]>>([]);
          return yield* OrchestratorMcpService.OrchestratorMcpService.pipe(
            Effect.provide(
              service(masterRepository, strategies, task, inputs, {
                project: existing.modelSelection,
                agentsCanAllowCodexCredits,
              }),
            ),
          );
        });
      const mcp = yield* mcpFor(existing, true);
      const request = { projectId, prompt: "Check the build", schedule };
      const allow = { codexFunding: "allow-credits", codexQuotaWait: "return-error" } as const;
      const unbound = { ...request, bindToCurrentThread: false };
      const refusal = (call: Effect.Effect<unknown, OrchestratorMcpFailure>) =>
        call.pipe(Effect.asVoid, Effect.flip);

      // Scheduling binds to the calling thread by default, whose own funding then applies.
      const bound = yield* refusal(mcp.scheduleTask(scope, { ...request, ...allow }));
      assert.equal(bound.code, "invalid_request");
      assert.include(bound.message, "t3_thread_configure");
      const boundTask = yield* mcpFor(
        { ...existing, threadId: ThreadId.make("thread:bound") },
        true,
      );
      for (const fields of [allow, { codexQuotaWait: "until-reset" } as const]) {
        const update = { scheduledTaskId: existing.id, ...fields };
        assert.equal(
          (yield* refusal(boundTask.updateScheduledTask(client, update))).code,
          "invalid_request",
        );
      }
      for (const codexFunding of ["allow-credits", "inherit"] as const) {
        const contradiction = { planUsageOnly: true, codexFunding };
        for (const call of [
          mcp.scheduleTask(scope, { ...unbound, ...contradiction }),
          mcp.updateScheduledTask(client, { scheduledTaskId: existing.id, ...contradiction }),
        ])
          assert.equal((yield* refusal(call)).code, "invalid_request");
      }
      const denied = yield* mcpFor(existing, false);
      const update = { scheduledTaskId: existing.id, ...allow };
      for (const call of [
        denied.scheduleTask(scope, { ...unbound, ...allow }),
        denied.updateScheduledTask(client, update),
      ])
        assert.equal((yield* refusal(call)).code, "capability_denied");
      assert.deepEqual(yield* Ref.get(inputs), []);

      yield* mcp.scheduleTask(scope, { ...unbound, ...allow });
      yield* mcp.updateScheduledTask(client, update);
      yield* denied.updateScheduledTask(client, {
        scheduledTaskId: existing.id,
        codexFunding: "plan-only",
      });
      assert.deepEqual(
        (yield* Ref.get(inputs)).map(({ codexFunding, codexQuotaWait }) => [
          codexFunding,
          codexQuotaWait,
        ]),
        [
          ["allow-credits", "return-error"],
          ["allow-credits", "return-error"],
          ["plan-only", undefined],
        ],
      );
    }),
  );

  it.effect("sets a check script only for full access and preserves its removal on retry", () =>
    Effect.gen(function* () {
      const inputs = yield* Ref.make<ReadonlyArray<ScheduledTaskUpsertInput>>([]);
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService.pipe(
        Effect.provide(
          service(
            masterRepository,
            yield* Ref.make<ReadonlyArray<ScheduledTask["workspaceStrategy"]>>([]),
            existing,
            inputs,
          ),
        ),
      );
      const script = "return { run: false };";
      const refused = yield* mcp
        .scheduleTask(client, { projectId, prompt: "Check the build", schedule, script })
        .pipe(Effect.flip);
      assert.equal(refused.code, "capability_denied");
      const fullAccess: McpInvocationScope = {
        ...client,
        client: { ...client.client!, access: "full-access" },
      };
      yield* mcp.scheduleTask(fullAccess, { projectId, prompt: "Check the build", schedule });
      const create = {
        projectId,
        prompt: "Check the build",
        schedule,
        script,
        clientRequestId: "check-build-with-script",
      };
      yield* mcp.scheduleTask(fullAccess, create);
      yield* mcp.updateScheduledTask(fullAccess, { scheduledTaskId: existing.id, script: null });
      yield* mcp.scheduleTask(fullAccess, create);
      assert.deepEqual(
        (yield* Ref.get(inputs)).map((input) => input.script),
        [undefined, script, null],
      );
    }),
  );
}

type TestServer = Layer.Success<typeof McpHttpServer.layerInProcessMcpServer>;
type LookupServices =
  | import("../peer/RemoteDelegation.ts").RemoteDelegation
  | Exclude<Layer.Services<typeof OrchestratorToolkitTestkit.layerOrchestratorToolkit>, TestServer>;
export function runForkChildLookup<E, F, X>({
  client,
  dependencies,
  layerOrchestratorService,
  server,
}: {
  client: McpInvocationScope;
  dependencies: (
    shells: readonly OrchestrationV2ThreadShell[],
    overrides: Partial<ThreadManagementService.ThreadManagementService["Service"]>,
  ) => Layer.Layer<LookupServices, E>;
  layerOrchestratorService: Layer.Layer<
    OrchestratorMcpService.OrchestratorMcpService,
    F,
    LookupServices
  >;
  server: Effect.Effect<
    {
      callTool: (args: {
        name: string;
        arguments: { threadId: string };
      }) => Effect.Effect<
        { content: unknown; structuredContent?: unknown; isError?: boolean | undefined },
        X,
        McpSchema.McpServerClient
      >;
    },
    never,
    TestServer
  >;
}) {
  it.effect("prefers exact child IDs in task status and cancellation", () => {
    const parent = liveThreadShell(ThreadId.make("mcp:parent"));
    const tasks = [
      completedDelegatedTask(parent, "example:key"),
      completedDelegatedTask(parent, "example%3Akey"),
    ];
    const shells = [parent, ...tasks.map((task) => liveThreadShell(task.childThreadId))];
    const cancelled: Array<{ taskId: NodeId; threadId: ThreadId }> = [];
    const scope: McpInvocationScope = {
      ...client,
      thread: {
        threadId: parent.id,
        providerInstanceId: parent.providerInstanceId,
        providerSessionId: "synthetic-delegating-session",
      },
      client: undefined,
    };
    return Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      for (const task of tasks) {
        const taskId = NodeId.make(task.childThreadId);
        const status = yield* mcp.taskStatus(scope, taskId);
        assert.equal(status.taskId, task.id);
        assert.equal(status.childThreadId, task.childThreadId);
        const cancel = yield* mcp.cancelTask(scope, { taskId });
        assert.equal(cancel.taskId, task.id);
      }
      assert.deepEqual(
        cancelled,
        tasks.map((task) => ({ taskId: task.id, threadId: task.childThreadId })),
      );
    }).pipe(
      Effect.provide(
        layerOrchestratorService.pipe(
          Layer.provide(
            dependencies(shells, {
              getThreadRecords: (id, _fields, filter) => {
                const shell = shells.find((row) => row.id === id);
                if (shell === undefined) return Effect.die(`Unexpected thread ID: ${id}`);
                const projection = idleThreadProjection(shell);
                if (id !== parent.id) return Effect.succeed(projection);
                const subagents = tasks.filter(
                  (task) => filter?.subagentIds?.includes(task.id) ?? true,
                );
                return Effect.succeed({ ...projection, subagents });
              },
              listAppOwnedChildThreadIds: () => Effect.succeed([]),
              cancelDelegatedTask: ({ taskId, command }) =>
                Effect.sync(() => {
                  cancelled.push({ taskId, threadId: command.threadId });
                }),
            }),
          ),
        ),
      ),
    );
  });

  it.effect("labels an attached FYI and names only a local sender", () => {
    const thread = liveThreadShell(ThreadId.make("mcp:fyi-reader"));
    const shells = [thread];
    const runId = RunId.make("run:fyi-reader:1");
    const fyi = (
      id: string,
      source: Record<string, string>,
      status = "completed",
      detail = "FYI body",
    ) => ({
      position: Number(id),
      visibility: "local",
      sourceThreadId: thread.id,
      sourceItemId: TurnItemId.make(`turn-item:fyi-reader:${id}`),
      item: {
        id: TurnItemId.make(`turn-item:fyi-reader:${id}`),
        type: "notification",
        runId,
        status,
        title: null,
        source: { kind: "agent_fyi", ...source },
        outcome: "updated",
        summary: "Sender",
        detail,
        updatedAt: thread.updatedAt,
      },
    });
    const rows = [
      fyi("0", { threadId: "thread:local-sender" }),
      fyi("1", { threadId: "thread:remote-sender", environmentId: "env-remote" }),
      fyi("2", { threadId: "thread:local-sender" }, "pending"),
      // Two-byte characters overflow the read budget, so the item is cut to fit.
      fyi("3", { threadId: "thread:local-sender" }, "completed", "é".repeat(20_000)),
    ];
    const scope: McpInvocationScope = {
      ...client,
      thread: {
        threadId: thread.id,
        providerInstanceId: thread.providerInstanceId,
        providerSessionId: "synthetic-fyi-reader-session",
      },
      client: undefined,
    };
    return Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const result = yield* mcp.readThread(scope, {
        threadId: thread.id,
        afterPosition: -1,
        limit: 3,
      });
      assert.deepEqual(
        result.items.map(({ runId, senderThreadId, title, text }) => ({
          runId,
          senderThreadId,
          title,
          text,
        })),
        [
          {
            runId,
            senderThreadId: ThreadId.make("thread:local-sender"),
            title: "FYI attached to this run (not a read receipt)",
            text: "Sender\nFYI body",
          },
          {
            runId,
            senderThreadId: undefined,
            title: "FYI attached to this run (not a read receipt)",
            text: "Sender\nFYI body",
          },
          { runId, senderThreadId: undefined, title: undefined, text: "Sender\nFYI body" },
        ],
      );
      const cut = yield* mcp.readThread(scope, {
        threadId: thread.id,
        itemId: rows[3]!.sourceItemId,
        maxCharsPerItem: 20_000,
      });
      assert.isTrue(cut.items[0]?.textTruncated);
      assert.equal(cut.items[0]?.title, "FYI attached to this run (not a read receipt)");
    }).pipe(
      Effect.provide(
        layerOrchestratorService.pipe(
          Layer.provide(
            dependencies(shells, {
              findThreadIdentity: (id) =>
                Effect.succeed(shells.find((shell) => shell.id === id) ?? null),
              getThreadRecords: () => Effect.succeed(idleThreadProjection(thread)),
              getProjectThreadRecords: () => Effect.succeed(idleThreadProjection(thread)),
              getReportingThreads: () => Effect.succeed([]),
              getPromptHelpers: () => Effect.succeed([]),
              getRunCount: () => Effect.succeed(1),
              getTimelinePage: (_threadId, options) =>
                Effect.succeed({
                  items: rows
                    .filter(
                      (row) => options.itemId === undefined || row.sourceItemId === options.itemId,
                    )
                    .slice(0, options.limit) as never,
                  totalItems: rows.length,
                  hasMore: false,
                  hasEarlier: false,
                }),
            }),
          ),
        ),
      ),
    );
  });

  const resetAt = "2099-01-01T05:00:00.000Z";
  const releaseAt = "2099-01-01T00:01:00.000Z";
  for (const cacheState of [
    { cache: "warm", cacheExpiresAt: "2099-01-01T00:45:00.000Z" },
    { cache: "cold" },
  ] as const) {
    it.effect(`lists and reads a held thread with a ${cacheState.cache} cache`, () => {
      const held = { ...cacheState, resetAt, releaseAt };
      const thread = {
        ...liveThreadShell(ThreadId.make("mcp:held")),
        keepWarmHold: { kind: "pin" as const, ...held },
      };
      const threads = [thread];
      return Effect.gen(function* () {
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
        const list = yield* mcp.listThreads(client, { allProjects: true });
        const read = yield* mcp.readThread(client, { threadId: thread.id });
        for (const summary of [list.threads[0]!, read.thread]) {
          assert.deepStrictEqual(summary.held, held);
        }
      }).pipe(
        Effect.provide(
          layerOrchestratorService.pipe(
            Layer.provide(
              dependencies(threads, {
                listActiveThreadPage: () => Effect.succeed({ total: 1, threads }),
                getShellSnapshot: () =>
                  Effect.succeed({
                    schemaVersion: 1,
                    snapshotSequence: 0,
                    threads,
                    archivedThreads: [],
                  }),
                findThreadIdentity: () => Effect.succeed(thread),
                getThreadRecords: () => Effect.succeed(idleThreadProjection(thread)),
                getProjectThreadRecords: () => Effect.succeed(idleThreadProjection(thread)),
                getReportingThreads: () => Effect.succeed([]),
                getPromptHelpers: () => Effect.succeed([]),
                getRunCount: () => Effect.succeed(1),
                getTimelinePage: () =>
                  Effect.succeed({ items: [], totalItems: 0, hasMore: false, hasEarlier: false }),
              }),
            ),
          ),
        ),
      );
    });
  }

  it.effect("reads a sibling by its prefixless delegate ID through MCP", () => {
    const parent = ThreadId.make("mcp:synthetic-parent");
    const sibling = (request: string) => ({
      ...liveThreadShell(ThreadId.make(`thread:delegated-task:${encodeURIComponent(request)}`)),
      lineage: {
        parentThreadId: parent,
        rootThreadId: parent,
        relationshipToParent: "subagent" as const,
      },
    });
    const caller = sibling("command:mcp:synthetic-parent:delegate-task:caller");
    const target = {
      ...sibling("command:mcp:synthetic-parent:delegate-task:target"),
      activeRunId: null,
      status: "completed" as const,
    };
    const shells = [liveThreadShell(parent), caller, target];
    const projection = (id: ThreadId) => {
      const shell = shells.find((row) => row.id === id);
      return shell === undefined
        ? Effect.die(`Expected a canonical synthetic thread ID, got ${id}`)
        : Effect.succeed(idleThreadProjection(shell));
    };
    const scope: McpInvocationScope = {
      ...client,
      thread: {
        threadId: caller.id,
        providerInstanceId: caller.providerInstanceId,
        providerSessionId: "synthetic-sibling-session",
      },
      client: undefined,
    };
    const toolkit = OrchestratorToolkitTestkit.layerOrchestratorToolkit.pipe(
      Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
      Layer.provide(
        dependencies(shells, {
          findThreadIdentity: (id) =>
            Effect.succeed(shells.find((shell) => shell.id === id) ?? null),
          getThreadRecords: projection,
          getProjectThreadRecords: ({ threadId }) => projection(threadId),
          getReportingThreads: () => Effect.succeed([]),
          getPromptHelpers: () => Effect.succeed([]),
          getRunCount: () => Effect.succeed(0),
          getTimelinePage: () =>
            Effect.succeed({ items: [], totalItems: 0, hasMore: false, hasEarlier: false }),
        }),
      ),
    );
    return Effect.gen(function* () {
      const callerServer = yield* server;
      const encoded = target.id.slice("thread:".length);
      const decoded = decodeURIComponent(encoded);
      assert.notEqual(decoded, encoded);
      const response = yield* callerServer.callTool({
        name: "t3_thread_read",
        arguments: { threadId: encoded },
      });
      assert.isFalse(response.isError ?? false, encodeJson(response.content));
      const result = yield* OrchestratorToolkitTestkit.decodeThreadReadResult(
        response.structuredContent,
      ).pipe(Effect.orDie);
      assert.equal(result.thread.threadId, target.id);
      assert.equal(result.thread.parentThreadId, parent);

      const miss = yield* callerServer.callTool({
        name: "t3_thread_read",
        arguments: { threadId: decoded },
      });
      assert.isTrue(miss.isError);
      assert.match(encodeJson(miss.content), /thread_not_found/);
      assert.include(encodeJson(miss.content), `thread:${decoded}`);
    }).pipe(
      Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
      Effect.provideService(McpSchema.McpServerClient, OrchestratorToolkitTestkit.client),
      Effect.provide(toolkit),
    );
  });
}

export function runForkAddressMiss<E>({
  failuresFor,
  bareId,
}: {
  bareId: ThreadId;
  failuresFor: (
    shells: readonly OrchestrationV2ThreadShell[],
  ) => Effect.Effect<Record<"read" | "send" | "wait", { code: string; message: string }>, E>;
}) {
  it.effect("suggests how to look up an address that matches nothing", () =>
    Effect.gen(function* () {
      const { read, send, wait } = yield* failuresFor([]);
      assert.equal(read.code, "thread_not_found");
      assert.include(read.message, `Thread ${bareId} was not found.`);
      assert.include(read.message, "t3_thread_search");
      assert.equal(send.code, "thread_not_found");
      assert.include(send.message, `Thread ${bareId} was not found.`);
      assert.include(send.message, "t3_thread_search");
      assert.equal(wait.code, "thread_not_found");
      assert.equal(wait.message, send.message);
    }),
  );
}

export function runForkThreadList<E>({
  service,
  pathQueries,
  client,
}: {
  service: Layer.Layer<OrchestratorMcpService.OrchestratorMcpService, E>;
  pathQueries: string[];
  client: McpInvocationScope;
}) {
  it.effect("filters both kinds of quota hold before paging", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const input = { allProjects: true, stalled: true, limit: 1 } as const;
      const first = yield* mcp.listThreads(client, input);
      const second = yield* mcp.listThreads(client, { ...input, cursor: first.nextCursor! });
      assert.equal(first.total, 2);
      assert.equal(first.nextCursor, 1);
      assert.deepStrictEqual(
        first.threads.map((thread) => thread.held?.account),
        ["spare@example.com"],
      );
      assert.deepStrictEqual(
        second.threads.map(({ stalled }) => [stalled?.kind, stalled?.subagentThreadId]),
        [["keep_warm", ThreadId.make("thread:b-native")]],
      );
      assert.equal(second.nextCursor, null);
    }).pipe(Effect.provide(service)),
  );

  it.effect("lists what uses a path, adding archived and deleted threads on request", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const active = yield* mcp.listThreads(client, { path: "/projects//project:a/./" });
      // The path is canonicalized before the lookup.
      assert.equal(pathQueries.at(-1), "/projects/project:a");
      assert.deepStrictEqual(active.threads, []);
      assert.deepStrictEqual(
        active.pathMatches?.map((match) => [match.threadId, match.status, match.relation]),
        [["thread:a-snoozed", "running", "exact"]],
      );
      assert.deepStrictEqual(
        active.projectPathMatches?.map((match) => [match.projectId, match.matchedField]),
        [["project:a", "projectRoot"]],
      );
      assert.isTrue(active.pathBound);
      const all = yield* mcp.listThreads(client, {
        path: "/projects/project:a",
        includeArchived: true,
        limit: 2,
      });
      assert.deepStrictEqual(
        all.pathMatches?.map((match) => [
          match.threadId,
          match.archived,
          match.deleted,
          match.settled,
          match.matchedField,
          match.matchedPath,
        ]),
        [
          ["thread:a-archived", true, false, true, "worktreePath", "/projects/project:a/wt"],
          ["thread:a-deleted", false, true, false, "worktreePath", "/projects/project:a/wt"],
        ],
      );
      assert.deepStrictEqual([all.total, all.nextCursor], [3, 2]);
      const rest = yield* mcp.listThreads(client, {
        path: "/projects/project:a",
        includeArchived: true,
        cursor: 2,
      });
      assert.deepStrictEqual(
        rest.pathMatches?.map((match) => match.threadId),
        ["thread:a-snoozed"],
      );
      // Projects and `pathBound` cover every match on every page.
      assert.deepStrictEqual([rest.projectPathMatches?.length, rest.pathBound], [1, true]);
      const unused = yield* mcp.listThreads(client, { path: "/elsewhere" });
      assert.deepStrictEqual(
        [unused.pathMatches, unused.projectPathMatches, unused.pathBound],
        [[], [], false],
      );
    }).pipe(Effect.provide(service)),
  );

  it.effect("refuses a relative path and filters a path lookup would ignore", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const relative = yield* mcp.listThreads(client, { path: "projects/a" }).pipe(Effect.flip);
      assert.equal(relative.code, "invalid_request");
      assert.include(relative.message, "absolute");
      const combined = yield* mcp
        .listThreads(client, { path: "/projects/project:a", allProjects: true, settled: false })
        .pipe(Effect.flip);
      assert.equal(combined.code, "invalid_request");
      assert.include(combined.message, "allProjects, settled");
      // Empty lists and an explicit includeSubagents are what form-filling clients send.
      const filled = yield* mcp.listThreads(client, {
        path: "/projects/project:a",
        statuses: [],
        includeSubagents: true,
      });
      assert.equal(filled.pathBound, true);
    }).pipe(Effect.provide(service)),
  );

  // regression: https://github.com/Alb11747/t3code/issues/225
  it.effect("refuses includeArchived without a path and names archived instead", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const refused = yield* mcp
        .listThreads(client, { allProjects: true, includeArchived: true })
        .pipe(Effect.flip);
      assert.equal(refused.code, "invalid_request");
      assert.include(refused.message, "`archived: true`");
      // Clients that fill every optional field send `false`.
      const filled = yield* mcp.listThreads(client, { allProjects: true, includeArchived: false });
      assert.isAbove(filled.total, 0);
    }).pipe(Effect.provide(service)),
  );
}

export function runProviderResolutionCases({
  parentThreadId,
  childThreadId,
  parentRunId,
  parentNodeId,
  taskId,
  projectId,
  codexInstanceId,
  scope,
  providerSnapshot,
  providerRegistryLayer,
  adapterRegistryLayer,
  parentProjection,
  childProjection,
  layerOrchestratorService,
  createWithStoppedWorker,
  otherServices,
}: ProviderResolutionFixtures) {
  it.effect.each([
    { name: "picks the only other provider offering it", alsoOnParent: false, twoClaudes: false },
    {
      name: "keeps the parent's provider when it offers it",
      alsoOnParent: true,
      twoClaudes: false,
    },
    {
      name: "keeps the ACP provider whose options expose it",
      alsoOnParent: false,
      twoClaudes: false,
      switchCatalog: true,
    },
    { name: "refuses when several providers offer it", alsoOnParent: false, twoClaudes: true },
    {
      name: "uses Claude Agent for an Opus family also advertised by Antigravity",
      alsoOnParent: false,
      twoClaudes: false,
      familyAlias: true,
    },
    {
      name: "keeps the caller's provider when it advertises the family",
      alsoOnParent: true,
      twoClaudes: false,
      familyAlias: true,
    },
    ...(["disabled", "missing family", "disabled for project"] as const).map((defaultRefusal) => ({
      name: `skips the default Opus provider when it is ${defaultRefusal}`,
      alsoOnParent: false,
      twoClaudes: false,
      familyAlias: true,
      defaultRefusal,
    })),
  ])("a model named without a provider $name", (testCase) =>
    Effect.gen(function* () {
      const { alsoOnParent, twoClaudes, familyAlias } = testCase;
      const defaultRefusal = "defaultRefusal" in testCase ? testCase.defaultRefusal : undefined;
      const switchCatalog = "switchCatalog" in testCase && testCase.switchCatalog === true;
      const options = switchCatalog ? [{ id: "catalog", value: "remote" }] : undefined;
      const claudeInstanceId = ProviderInstanceId.make("claudeAgent");
      const otherClaudeInstanceId = ProviderInstanceId.make("claude_work");
      const dispatched = yield* Ref.make<ReadonlyArray<unknown>>([]);
      const task = {
        id: taskId,
        threadId: parentThreadId,
        runId: parentRunId,
        parentNodeId,
        origin: "app_owned",
        createdBy: "agent",
        driver: ProviderDriverKind.make("claudeAgent"),
        providerInstanceId: claudeInstanceId,
        providerThreadId: null,
        childThreadId,
        nativeTaskRef: null,
        prompt: "Summarize the diff.",
        title: null,
        model: "claude-opus-5-5",
        status: "running",
        result: null,
        startedAt: null,
        completedAt: null,
      };
      const claude = (instanceId: ProviderInstanceId) =>
        providerSnapshot({
          instanceId,
          driver: ProviderDriverKind.make("claudeAgent"),
          model: "claude-opus-5-5",
        });
      const codex = providerSnapshot({
        instanceId: codexInstanceId,
        driver: ProviderDriverKind.make(switchCatalog ? "acpRegistry" : "codex"),
        model: "gpt-5.4",
      });
      const otherProviders = [
        {
          ...claude(claudeInstanceId),
          ...(defaultRefusal === "disabled" ? { enabled: false } : {}),
          ...(defaultRefusal === "missing family" ? { models: [] } : {}),
        },
        ...(twoClaudes || defaultRefusal !== undefined ? [claude(otherClaudeInstanceId)] : []),
        ...(familyAlias
          ? [
              providerSnapshot({
                instanceId: ProviderInstanceId.make("antigravity"),
                driver: ProviderDriverKind.make("antigravity"),
                model: "claude-opus-5-6",
              }),
            ]
          : []),
      ];
      const layerDependencies = Layer.mergeAll(
        NodeServices.layer,
        NodeCrypto.layer,
        layerDelegation({
          hasReceipt: () => Effect.succeed(false),
          assertProviderInstanceEnabled: () => Effect.void,
          isProviderInstanceEnabledForProject: ({ instanceId }) =>
            Effect.succeed(
              defaultRefusal !== "disabled for project" || instanceId !== claudeInstanceId,
            ),
          getThreadRecords: (threadId) =>
            threadId === parentThreadId
              ? Ref.get(dispatched).pipe(
                  Effect.map((commands) => parentProjection(commands.length > 0 ? [task] : [])),
                )
              : Effect.succeed(childProjection),
          dispatch: (command) =>
            Ref.update(dispatched, (commands) => [...commands, command]).pipe(
              Effect.as({
                sequence: 1,
                storedEvents: [
                  {
                    sequence: 1,
                    commandId: null,
                    event: { type: "subagent.updated", payload: task },
                  },
                ],
              } as never),
            ),
        }),
        ServerSettings.layerTest(),
        providerRegistryLayer([
          alsoOnParent
            ? {
                ...codex,
                models: [
                  ...codex.models,
                  { slug: "claude-opus-5-5", name: "Opus", isCustom: false, capabilities: null },
                ],
              }
            : switchCatalog
              ? {
                  ...codex,
                  models: codex.models.map((model) => ({
                    ...model,
                    capabilities: {
                      optionDescriptors: [
                        {
                          id: "catalog",
                          label: "Catalog",
                          type: "select" as const,
                          currentValue: "local",
                          options: [{ id: "remote", label: "Remote" }],
                        },
                      ],
                    },
                  })),
                }
              : codex,
          ...otherProviders,
        ]),
        adapterRegistryLayer([codexInstanceId, ...otherProviders.map((p) => p.instanceId)]),
        otherServices,
      );

      yield* Effect.gen(function* () {
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        const delegate = service.delegateTask(scope, {
          task: "Summarize the diff.",
          target: {
            model: familyAlias ? "claude-opus" : "claude-opus-5-5",
            ...(options === undefined ? {} : { options }),
          },
          mode: "async",
          clientRequestId: "delegate-model-only",
        });
        if (twoClaudes) {
          const error = yield* delegate.pipe(Effect.flip);
          assert.equal(error.code, "invalid_request");
          assert.include(error.message, "claudeAgent, claude_work");
          assert.lengthOf(yield* Ref.get(dispatched), 0);
          return;
        }
        yield* delegate;
        const commands = yield* Ref.get(dispatched);
        assert.equal(commands.length, 1);
        const request = commands[0] as Extract<
          OrchestrationV2ServerCommand,
          { type: "delegated_task.request" }
        >;
        assert.deepEqual(request.modelSelection, {
          instanceId:
            alsoOnParent || switchCatalog
              ? codexInstanceId
              : defaultRefusal === undefined
                ? claudeInstanceId
                : otherClaudeInstanceId,
          model: "claude-opus-5-5",
          ...(options === undefined ? {} : { options }),
        });
      }).pipe(Effect.provide(layerOrchestratorService.pipe(Layer.provide(layerDependencies))));
    }),
  );

  it.effect("gives a delegated child its own account, refusing one its hub lacks first", () =>
    Effect.gen(function* () {
      const dispatched = yield* Ref.make<ReadonlyArray<unknown>>([]);
      const task = {
        id: taskId,
        threadId: parentThreadId,
        runId: parentRunId,
        parentNodeId,
        origin: "app_owned",
        createdBy: "agent",
        driver: ProviderDriverKind.make("codex"),
        providerInstanceId: codexInstanceId,
        providerThreadId: null,
        childThreadId,
        nativeTaskRef: null,
        prompt: "Summarize the diff.",
        title: null,
        model: "gpt-5.4",
        status: "running",
        result: null,
        startedAt: null,
        completedAt: null,
      };
      const layerDependencies = Layer.mergeAll(
        NodeServices.layer,
        NodeCrypto.layer,
        layerDelegation({
          hasReceipt: () => Effect.succeed(false),
          getThreadRecords: (threadId) =>
            Effect.succeed(
              threadId === parentThreadId ? parentProjection([task]) : childProjection,
            ),
          dispatch: (command) =>
            Ref.update(dispatched, (commands) => [...commands, command]).pipe(
              Effect.as({
                sequence: 1,
                storedEvents: [
                  {
                    sequence: 1,
                    commandId: null,
                    event: { type: "subagent.updated", payload: task },
                  },
                ],
              } as never),
            ),
        }),
        providerRegistryLayer([
          providerSnapshot({
            instanceId: codexInstanceId,
            driver: ProviderDriverKind.make("codex"),
            model: "gpt-5.4",
          }),
        ]),
        adapterRegistryLayer([codexInstanceId]),
        otherServices,
        ServerSettings.layerTest({ agentsCanAllowCodexCredits: false }),
        Layer.succeed(ThreadAccountService.ThreadAccounts, {
          ...ThreadAccountService.ThreadAccounts.defaultValue(),
          launchChoice: ({ instanceId, account, stall = true }) =>
            account === "spare@example.com"
              ? Effect.succeed({
                  sourceId: UsageLimitSourceId.make("hub"),
                  account: RouterAccountAlias.make("account-2222222222222222"),
                  stall,
                  instanceId,
                })
              : Effect.fail(
                  new ThreadAccountError({
                    detail: `No account on that hub is named "${account}".`,
                  }),
                ),
        }),
      );

      yield* Effect.gen(function* () {
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        const refused = yield* service
          .delegateTask(scope, {
            task: "Summarize the diff.",
            target: { account: "nobody@example.com" },
            clientRequestId: "delegate-account-refused",
          })
          .pipe(Effect.flip);
        assert.equal(refused.code, "invalid_request");
        assert.equal(
          refused.message,
          'No account on that hub is named "nobody@example.com". Nothing was created.',
        );
        const contradiction = yield* service
          .delegateTask(scope, {
            task: "Summarize the diff.",
            target: { planUsageOnly: true, codexFunding: "inherit" },
            clientRequestId: "delegate-contradiction",
          })
          .pipe(Effect.flip);
        assert.equal(contradiction.code, "invalid_request");
        // Fork: the owner has not let agents turn on paid credits.
        const credits = yield* service
          .delegateTask(scope, {
            task: "Summarize the diff.",
            target: { codexFunding: "allow-credits" },
            clientRequestId: "delegate-credits-refused",
          })
          .pipe(Effect.flip);
        assert.equal(credits.code, "capability_denied");
        assert.deepEqual(yield* Ref.get(dispatched), []);

        yield* service.delegateTask(scope, {
          task: "Summarize the diff.",
          target: {
            codexFunding: "plan-only",
            codexQuotaWait: "return-error",
            account: "spare@example.com",
            waitWhenOut: true,
            compactionLimits: { reminder: 250_000, autoCompact: "off", provider: 300_000 },
            compactAfterIdle: "once",
          },
          clientRequestId: "delegate-account",
        });
        yield* service.delegateTask(scope, {
          task: "Summarize the diff.",
          clientRequestId: "delegate-inherits",
        });
        const [explicit, omitted] = (yield* Ref.get(dispatched)) as ReadonlyArray<{
          readonly accountChoice?: unknown;
          readonly compactionLimits?: CompactionLimits;
          readonly compactAfterIdle?: boolean | "once" | null;
          readonly codexFunding?: string;
          readonly codexQuotaWait?: string;
        }>;
        assert.deepEqual(
          [explicit?.codexFunding, explicit?.codexQuotaWait],
          ["plan-only", "return-error"],
        );
        assert.notProperty(omitted, "codexFunding");
        assert.notProperty(omitted, "codexQuotaWait");
        // The child gets its own limits only when asked; it never inherits the parent's.
        assert.deepEqual(explicit?.compactionLimits, {
          reminder: 250_000,
          autoCompact: "off",
          provider: 300_000,
        });
        assert.notProperty(omitted, "compactionLimits");
        assert.equal(explicit?.compactAfterIdle, "once");
        assert.notProperty(omitted, "compactAfterIdle");
        assert.deepEqual(explicit?.accountChoice, {
          sourceId: "hub",
          account: "account-2222222222222222",
          stall: true,
          instanceId: codexInstanceId,
        });
        assert.notProperty(omitted, "accountChoice");
      }).pipe(Effect.provide(layerOrchestratorService.pipe(Layer.provide(layerDependencies))));
    }),
  );

  it.effect("stores a created thread's account before its first message, once per batch", () =>
    Effect.gen(function* () {
      const driver = ProviderDriverKind.make("codex");
      const cwd = yield* checkpointWorkspace("mcp-create-account");
      const layerRegistry = ProviderAdapterRegistry.layerFromAdapters([
        {
          instanceId: codexInstanceId,
          driver,
          getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
          planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
          openSession: () =>
            Effect.die("These tests exercise committed commands before provider execution."),
        },
      ]);
      const layerDatabase = SqlitePersistence.layerMemory;
      const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
        { name: "mcp-create-account", runtimePolicyOverride: { cwd } },
        layerRegistry,
        { databaseLayer: layerDatabase, runEffectWorker: false },
      );
      const layerSettings = ServerSettings.layerTest({
        providerInstances: { [codexInstanceId]: { driver: "codex", enabled: true } },
        agentsCanAllowCodexCredits: false,
      });
      const layerThreads = ThreadManagementService.layer.pipe(
        Layer.provideMerge(layerOrchestrator),
        Layer.provide(
          LegacyV1ThreadImporter.layer.pipe(
            Layer.provide(layerOrchestrator),
            Layer.provide(layerDatabase),
          ),
        ),
        Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
        Layer.provideMerge(layerSettings),
      );
      // Flipped after the first batch: an accepted retry must not resolve its account again.
      const hub = { renamed: false, resolved: 0 };
      const choice = {
        sourceId: UsageLimitSourceId.make("hub"),
        account: RouterAccountAlias.make("account-2222222222222222"),
        stall: false,
        instanceId: codexInstanceId,
      };
      const { peer, layer } = launchPeer();
      const owner = "<t3-thread://v2/remote/owner>";
      const layerTest = layerOrchestratorService.pipe(
        Layer.provide(layer),
        Layer.provideMerge(layerThreads),
        Layer.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            layerRegistry,
            layerSettings,
            providerRegistryLayer([
              providerSnapshot({ instanceId: codexInstanceId, driver, model: "gpt-5.4" }),
            ]),
            otherServices,
            Layer.succeed(ThreadAccountService.ThreadAccounts, {
              ...ThreadAccountService.ThreadAccounts.defaultValue(),
              launchChoice: () =>
                Effect.suspend(() => {
                  hub.resolved += 1;
                  return hub.renamed
                    ? Effect.fail(new ThreadAccountError({ detail: "No such account." }))
                    : Effect.succeed(choice);
                }),
              serving: ({ requested }) => Effect.succeed({ serving: null, requested }),
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        yield* orchestrator.dispatch({
          type: "thread.create",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("parent:create"),
          threadId: parentThreadId,
          projectId,
          title: "MCP parent",
          modelSelection: { instanceId: codexInstanceId, model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("parent:start"),
          threadId: parentThreadId,
          messageId: MessageId.make("parent:message"),
          text: "Create threads.",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
        });
        const request = {
          threads: [
            {
              target: {
                account: "spare@example.com",
                codexFunding: "plan-only",
                codexQuotaWait: "return-error",
              },
              prompt: "Start work.",
            },
            { target: { account: null }, prompt: "Start other work.", reportTo: owner },
          ],
          clientRequestId: "create-account",
        } as const;
        // Fork: a batch with one refused grant creates none of its threads.
        const credits = yield* service
          .createThreads(scope, {
            threads: [
              { prompt: "Start work." },
              { target: { codexFunding: "allow-credits" }, prompt: "Start work." },
            ],
          })
          .pipe(Effect.flip);
        assert.equal(credits.code, "capability_denied");
        assert.equal((yield* orchestrator.getShellSnapshot()).threads.length, 1);
        const refusedOwner = yield* service
          .createThreads(scope, {
            threads: [{ title: "First" }, { title: "Second", reportTo: owner }],
          })
          .pipe(Effect.flip);
        assert.equal(refusedOwner.message, "Archived owner.");
        assert.equal((yield* orchestrator.getShellSnapshot()).threads.length, 1);
        peer.archived = false;
        const first = yield* createWithStoppedWorker(service.createThreads(scope, request), 2);
        peer.archived = true;
        const createdThreadId = first.threads[0]!.threadId;
        const [creationBatch, firstRun] = yield* orchestrator
          .streamStoredEventsFrom({ threadId: createdThreadId })
          .pipe(
            Stream.filter(
              ({ event }) => event.type === "thread.created" || event.type === "run.created",
            ),
            Stream.take(2),
            Stream.runCollect,
          );
        assert.equal(creationBatch?.commandId, firstRun?.commandId);
        assert.equal(firstRun?.event.type, "run.created");
        assert.deepEqual(
          creationBatch?.event.type === "thread.created"
            ? creationBatch.event.payload.accountChoice
            : undefined,
          choice,
        );
        const [chosen, automatic] = yield* Effect.forEach(first.threads, (thread) =>
          orchestrator.getThreadProjection(thread.threadId),
        );
        assert.deepEqual(chosen?.thread.accountChoice, choice);
        assert.deepEqual(
          [chosen?.thread.codexFunding, chosen?.thread.codexQuotaWait],
          ["plan-only", "return-error"],
        );
        assert.equal(chosen?.messages.length, 1);
        assert.isUndefined(automatic?.thread.accountChoice);
        assert.equal(automatic?.thread.reportTo?.environmentId, "remote");
        assert.equal(automatic?.thread.reportTo?.threadId, "owner");
        assert.equal(hub.resolved, 1);
        assert.deepEqual(
          first.threads.map(({ startOutcome }) =>
            startOutcome?.state === "failed" ? undefined : startOutcome?.account,
          ),
          [{ serving: null, requested: "spare@example.com" }, { serving: null }],
        );

        hub.renamed = true;
        assert.deepEqual(
          yield* createWithStoppedWorker(service.createThreads(scope, request), 2),
          first,
        );
        assert.equal(hub.resolved, 1);
        // A new batch still resolves first, and creates nothing when its account is gone.
        const refused = yield* service
          .createThreads(scope, { ...request, clientRequestId: "create-account-2" })
          .pipe(Effect.flip);
        assert.equal(refused.message, "No such account. Nothing was created.");
      }).pipe(Effect.provide(layerTest));
    }),
  );
}
