// @effect-diagnostics-next-line nodeBuiltinImport:off -- Use the external sender's HMAC implementation.
import * as NodeCrypto from "node:crypto";

import * as NodePlatformCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  OrchestratorMcpSaveScheduledTaskInput,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as ProviderAdapters from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Launch from "../orchestration-v2/ThreadLaunchService.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as Projects from "../project/ProjectService.ts";
import * as Providers from "../provider/ProviderRegistry.ts";
import * as Schedules from "../scheduledTasks/ScheduledTaskService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as Secrets from "../secrets/SecretRequests.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Git from "../vcs/GitVcsDriver.ts";
import type { McpInvocationScope } from "./McpInvocationContext.ts";
import * as Mcp from "./OrchestratorMcpService.ts";

const decodeScheduledTaskInput = Schema.decodeUnknownSync(OrchestratorMcpSaveScheduledTaskInput);

const dependencies = Layer.mergeAll(
  NodePlatformCrypto.layer,
  NodeServices.layer,
  Sqlite.layerMemory,
  ServerSettings.layerTest(),
  ManagedPolicy.layerTest(),
  Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
    namedProjectsRoot: "/projects",
    isScratchProject: () => Effect.succeed(false),
  }),
  Layer.mock(Projects.ProjectService)({}),
  Layer.mock(Providers.ProviderRegistry)({}),
  Layer.mock(ProviderAdapters.ProviderAdapterRegistryV2)({}),
  Layer.mock(Threads.ThreadManagementService)({}),
  Layer.mock(Launch.ThreadLaunchService)({}),
  Layer.mock(Git.GitVcsDriver)({}),
  Layer.mock(Secrets.SecretRequests)({}),
  Layer.mock(RemoteDelegation.RemoteDelegation)({}),
  Layer.mock(Scheduler.Scheduler)({ register: () => Effect.void }),
);

const client: McpInvocationScope = {
  environmentId: EnvironmentId.make("schedule-test"),
  requestNamespace: "client",
  thread: undefined,
  client: { sessionId: "client", label: "Test", access: "full-access" },
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

const fixture = Effect.gen(function* () {
  const schedules = yield* Schedules.ScheduledTaskService;
  const { task } = yield* schedules.upsert({
    title: "Scheduled review",
    prompt: "Review",
    projectId: ProjectId.make("project"),
    schedule: { type: "interval", everyMs: 60_000 },
    enabled: true,
    workspaceStrategy: { type: "root" },
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test" },
    runtimeMode: "full-access",
    interactionMode: "default",
  });
  return { schedules, id: task.id };
});

const layer = Schedules.layer.pipe(Layer.provideMerge(dependencies));

it.effect("an MCP edit cannot recreate a concurrently deleted schedule", () =>
  Effect.gen(function* () {
    const { schedules, id } = yield* fixture;
    const editing = {
      ...schedules,
      list: () => schedules.list().pipe(Effect.tap(() => schedules.delete({ id }))),
    };
    const result = yield* Mcp.OrchestratorMcpService.pipe(
      Effect.flatMap((mcp) =>
        mcp.updateScheduledTask(client, { scheduledTaskId: id, enabled: false }),
      ),
      Effect.provide(Mcp.layer),
      Effect.provideService(Schedules.ScheduledTaskService, editing),
      Effect.result,
    );
    expect((yield* schedules.list()).tasks).toEqual([]);
    expect(result._tag).toBe("Failure");
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "moves a signed webhook task and accepts its original credentials in the new thread",
  () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("project");
      const original = ThreadId.make("thread:original");
      const destination = ThreadId.make("thread:destination");
      const sent = yield* Deferred.make<ThreadId>();
      const thread = (id: ThreadId) =>
        ({
          id,
          projectId,
          archivedAt: null,
          deletedAt: null,
          runtimeMode: "full-access",
          interactionMode: "default",
        }) as const;

      yield* Effect.gen(function* () {
        const schedules = yield* Schedules.ScheduledTaskService;
        const mcp = yield* Mcp.OrchestratorMcpService;
        const secret = "test-signing-secret";
        const { task } = yield* schedules.upsert({
          title: "Webhook review",
          prompt: "Review",
          projectId,
          threadId: original,
          threadMode: "continue",
          schedule: {
            type: "webhook",
            signature: { header: "x-signature", encoding: "hex", prefix: "sha256=", secret },
          },
          enabled: true,
          delivery: "queue",
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        const decoded = decodeScheduledTaskInput({
          scheduledTaskId: task.id,
          threadId: destination,
        });
        const moved = yield* mcp.updateScheduledTask(client, {
          ...decoded,
          scheduledTaskId: task.id,
        });
        expect(moved.boundThreadId).toBe(destination);

        const [saved] = (yield* schedules.list()).tasks;
        expect(task.webhook?.url).toContain("https://hooks.example.test/");
        expect(saved?.webhook).toEqual(task.webhook);

        const bodyText = "{}";
        const body = new TextEncoder().encode(bodyText);
        const token = task.webhook!.path.split("/").at(-1)!;
        const signature = NodeCrypto.createHmac("sha256", secret).update(body).digest("hex");
        const request = {
          hookId: task.id,
          token,
          method: "POST",
          path: task.webhook!.path,
          query: "",
          body,
          bodyText,
        };
        expect(yield* schedules.triggerWebhook({ ...request, headers: {} })).toMatchObject({
          _tag: "rejected_signature",
        });
        const result = yield* schedules.triggerWebhook({
          ...request,
          headers: { "x-signature": `sha256=${signature}` },
        });
        expect(result).toMatchObject({ _tag: "accepted", outcome: "accepted" });
        expect(yield* Deferred.await(sent)).toBe(destination);
      }).pipe(
        Effect.provide(
          Mcp.layer.pipe(
            Layer.provideMerge(Schedules.layer),
            Layer.provide(
              Layer.mergeAll(
                Layer.mock(Threads.ThreadManagementService)({
                  getThreadShell: (id) => Effect.succeed(thread(id) as never),
                  getProjectThreadRecords: ({ threadId }) =>
                    Effect.succeed({ thread: thread(threadId) } as never),
                  sendToThread: ({ threadId }) =>
                    Deferred.succeed(sent, threadId).pipe(Effect.as({} as never)),
                  getThreadRecords: () => Effect.succeed({ runs: [], messages: [] } as never),
                }),
                Layer.succeed(
                  Schedules.ScheduledTaskWebhookOrigin,
                  Effect.succeed({ relayHookBaseUrl: "https://hooks.example.test" }),
                ),
              ),
            ),
            Layer.provide(dependencies),
          ),
        ),
      );
    }),
);
