import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { CommandId } from "@t3tools/contracts/baseSchemas";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import { layerTest as layerRuntime, send } from "../../orchestration-v2/ThreadStop.fork.testkit.ts";
import type { CoreFixtures } from "./core.test.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpHttpServer from "../McpHttpServer.ts";
import * as McpInvocationContext from "../McpInvocationContext.ts";
import * as McpToolAccessTestkit from "../McpToolAccess.testkit.ts";

export function runCoreForkSuite({
  serverService,
  historyReads,
  threadId,
  scope,
  client,
  declaredFailure,
  threadToolkitWithProviders,
  clientScope,
  layerThreadServer,
  scheduledTask,
}: CoreFixtures) {
  it.effect("run_scheduled_task_now reports a skip beside the previous failure", () => {
    const task = {
      ...scheduledTask("task-checked", "full-access"),
      lastRunStatus: "failed" as const,
      lastRunError: "earlier failure",
      runCount: 1,
    };
    const scriptCheck = { at: task.createdAt, outcome: "skip", message: "nothing due" };
    return Effect.gen(function* () {
      const server = yield* serverService;
      const result = yield* server
        .callTool({ name: "run_scheduled_task_now", arguments: { taskId: task.id } })
        .pipe(
          Effect.provideService(
            McpInvocationContext.McpInvocationContext,
            clientScope("full-access"),
          ),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      expect(result.structuredContent).toMatchObject({
        threadId: null,
        scriptCheck,
        lastRunStatus: "failed",
        lastRunError: "earlier failure",
        runCount: 1,
      });
    }).pipe(
      Effect.provide(
        layerThreadServer({
          wrapScheduledTasks: () => ({
            list: () => Effect.succeed({ tasks: [task] }),
            runNow: () => Effect.succeed({ task, threadId: null, scriptCheck }),
          }),
        }),
      ),
    );
  });
  it.effect(
    "t3_queue hides inbox-only messages from list and read without scanning history",
    () => {
      const reads: Array<string> = [];
      return Effect.gen(function* () {
        const server = yield* serverService;
        const call = (args: Record<string, unknown>) =>
          server
            .callTool({ name: "t3_queue", arguments: args })
            .pipe(
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
              Effect.provideService(McpSchema.McpServerClient, client),
            );
        const listed = yield* call({ action: "list" });
        const read = yield* call({ action: "read", queuedRunId: "run:queued" });
        expect(listed.structuredContent).toEqual({ items: [], nextCursor: null });
        expect(read.isError).toBe(true);
        expect(reads).toEqual([]);
      }).pipe(
        Effect.provide(
          threadToolkitWithProviders([]).pipe(
            Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
            Layer.provide(NodeCrypto.layer),
            Layer.provide(
              historyReads(reads, { attachments: [], dispatched: [], inboxOnly: true }),
            ),
          ),
        ),
      );
    },
  );
  it.effect.each([undefined, true, false])(
    "enforces the owner's agent credit setting (%s)",
    (optIn) => {
      const shell = McpToolAccessTestkit.liveThreadShell(threadId);
      const commands: Array<OrchestrationV2ServerCommand> = [];
      return Effect.gen(function* () {
        const server = yield* serverService;
        for (const codexFunding of ["allow-credits", "plan-only", "inherit"] as const) {
          const result = yield* server
            .callTool({ name: "t3_thread_configure", arguments: { codexFunding } })
            .pipe(
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
              Effect.provideService(McpSchema.McpServerClient, client),
            );
          if (optIn === false && codexFunding === "allow-credits") {
            expect(declaredFailure(result)).toMatchObject({ code: "capability_denied" });
            expect(commands).toEqual([]);
          } else {
            expect(
              result.isError,
              result.content.map((part) => ("text" in part ? part.text : part.type)).join(" "),
            ).toBe(false);
            expect(commands.at(-1)).toMatchObject({ codexFunding });
          }
        }
        const saved = commands.length;
        const withFlag = (codexFunding: "allow-credits" | "inherit" | "plan-only") =>
          server
            .callTool({
              name: "t3_thread_configure",
              arguments: { planUsageOnly: true, codexFunding },
            })
            .pipe(
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
              Effect.provideService(McpSchema.McpServerClient, client),
            );
        for (const codexFunding of ["allow-credits", "inherit"] as const) {
          expect(declaredFailure(yield* withFlag(codexFunding))).toMatchObject({
            code: "invalid_request",
            message: expect.stringContaining("Drop codexFunding"),
          });
        }
        expect(commands).toHaveLength(saved);
        expect((yield* withFlag("plan-only")).isError).toBe(false);
      }).pipe(
        Effect.provide(
          threadToolkitWithProviders([], optIn).pipe(
            Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
            Layer.provide(NodeCrypto.layer),
            Layer.provide(layerRecordingCommands(shell, commands)),
          ),
        ),
      );
    },
  );

  it.effect("configuring a Codex family dispatches reasoningEffort for the effort alias", () => {
    const shell = McpToolAccessTestkit.liveThreadShell(threadId, {
      runtimeMode: "approval-required",
    });
    const commands: Array<OrchestrationV2ServerCommand> = [];
    const provider: ServerProvider = {
      instanceId: shell.providerInstanceId,
      driver: ProviderDriverKind.make("codex"),
      enabled: true,
      installed: true,
      status: "ready",
      version: "test",
      auth: { status: "authenticated" },
      checkedAt: "2026-01-01T00:00:00Z",
      skills: [],
      slashCommands: [],
      models: [
        {
          slug: "gpt-6.2-sol",
          name: "GPT Sol",
          isCustom: false,
          capabilities: {
            optionDescriptors: [
              {
                id: "reasoningEffort",
                label: "Reasoning",
                type: "select",
                options: [{ id: "high", label: "High" }],
              },
            ],
          },
        },
      ],
    };
    return Effect.gen(function* () {
      const server = yield* serverService;
      const result = yield* server
        .callTool({
          name: "t3_thread_configure",
          arguments: { modelSelection: { model: "gpt-sol", options: { effort: "high" } } },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      expect(
        result.isError,
        result.content.map((part) => ("text" in part ? part.text : part.type)).join(" "),
      ).toBe(false);
      expect(commands).toMatchObject([
        {
          modelSelection: {
            instanceId: shell.providerInstanceId,
            model: "gpt-6.2-sol",
            options: [{ id: "reasoningEffort", value: "high" }],
          },
        },
      ]);
    }).pipe(
      Effect.provide(
        threadToolkitWithProviders([provider]).pipe(
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provide(NodeCrypto.layer),
          Layer.provide(layerRecordingCommands(shell, commands)),
        ),
      ),
    );
  });
}

function layerRecordingCommands(
  shell: ReturnType<typeof McpToolAccessTestkit.liveThreadShell>,
  commands: OrchestrationV2ServerCommand[],
) {
  return Layer.effect(
    ThreadManagement.ThreadManagementService,
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threads = yield* ThreadManagement.ThreadManagementService;
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:" + shell.id),
        threadId: shell.id,
        projectId: shell.projectId,
        title: shell.title,
        modelSelection: shell.modelSelection,
        runtimeMode: shell.runtimeMode,
        interactionMode: shell.interactionMode,
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* send(shell.id, "Configure this thread", "start_immediately");
      return ThreadManagement.ThreadManagementService.of({
        ...threads,
        dispatch: (command) =>
          threads.dispatch(command).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                commands.push(command);
              }),
            ),
          ),
      });
    }),
  ).pipe(Layer.provide(layerRuntime));
}
