import { CommandId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpSaveScheduledTaskInput } from "@t3tools/contracts/orchestratorMcp";
import * as Schema from "effect/Schema";
import * as Hex from "effect/encoding/Hex";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import { layerTest as layerRuntime } from "../orchestration-v2/ThreadStop.fork.testkit.ts";
import type { OrchestratorMcpServiceSchedulesFixtures } from "./OrchestratorMcpService.schedules.test.ts";
import { expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as Schedules from "../scheduledTasks/ScheduledTaskService.ts";
import * as Mcp from "./OrchestratorMcpService.ts";

const decodeScheduledTaskInput = Schema.decodeEffect(OrchestratorMcpSaveScheduledTaskInput);

export function runOrchestratorMcpServiceSchedulesForkSuite({
  dependencies,
  client,
}: OrchestratorMcpServiceSchedulesFixtures) {
  it.effect(
    "moves a signed webhook task and accepts its original credentials in the new thread",
    () =>
      Effect.gen(function* () {
        const projectId = ProjectId.make("project");
        const original = ThreadId.make("thread:original");
        const destination = ThreadId.make("thread:destination");
        const sent = yield* Deferred.make<ThreadId>();

        // Fresh: `dependencies` builds the same memoized thread and schedule layers, which would
        // otherwise replace this runtime and the schedule service that sees `sent` and the origin.
        const layerThreads = Layer.effect(
          Threads.ThreadManagementService,
          Effect.gen(function* () {
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            const threads = yield* Threads.ThreadManagementService;
            for (const threadId of [original, destination]) {
              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make("create:" + threadId),
                threadId,
                projectId,
                title: threadId,
                modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test" },
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: null,
                createdBy: "user",
                creationSource: "web",
              });
            }
            return Threads.ThreadManagementService.of({
              ...threads,
              sendToThread: (input) =>
                threads
                  .sendToThread(input)
                  .pipe(Effect.tap(() => Deferred.succeed(sent, input.threadId))),
            });
          }),
        ).pipe(Layer.provide(Layer.fresh(layerRuntime)));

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
            sendMode: "queue",
            workspaceStrategy: { type: "root" },
            modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test" },
            runtimeMode: "full-access",
            interactionMode: "default",
          });
          const decoded = yield* decodeScheduledTaskInput({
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
          const signature = yield* Effect.promise(async () => {
            const key = await crypto.subtle.importKey(
              "raw",
              new TextEncoder().encode(secret),
              { name: "HMAC", hash: "SHA-256" },
              false,
              ["sign"],
            );
            return Hex.encode(new Uint8Array(await crypto.subtle.sign("HMAC", key, body)));
          });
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
              Layer.provideMerge(Layer.fresh(Schedules.layer)),
              Layer.provide(
                Layer.mergeAll(
                  layerThreads,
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
}
