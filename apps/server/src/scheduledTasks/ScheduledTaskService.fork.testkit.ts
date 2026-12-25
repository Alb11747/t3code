import type { DeliveryFixtures } from "./ScheduledTaskService.fork.test.ts";
import { layerTest as layerRuntime } from "../orchestration-v2/ThreadStop.fork.testkit.ts";
import { layerTest as settingsTest } from "../serverSettings.ts";
function layerThreads(
  handlers: Partial<ThreadManagementService.ThreadManagementService["Service"]>,
) {
  return Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.map(ThreadManagementService.ThreadManagementService, (threads) => ({
      ...threads,
      ...handlers,
    })),
  ).pipe(Layer.provide(layerRuntime));
}

import { assert, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import {
  MessageId,
  ProjectId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ScheduledTaskUpsertInput } from "@t3tools/contracts/scheduledTask";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as Deferred from "effect/Deferred";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";

export function runScheduledTaskServiceForkSuite({
  insertRow,
  threadShell,
  layerScheduleServices,
}: DeliveryFixtures) {
  it.effect("an auto run an older version left running is counted, then follows its turn", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = "2026-09-09T12:00:00.000Z";
      const taskId = "task:pending-auto";
      const threadId = ThreadId.make("thread:pending-auto");
      const projectId = ProjectId.make("project:pending-auto");
      const messageId = MessageId.make("scheduled-task-message:pending-auto");
      const run = { id: RunId.make("run:pending-auto"), userMessageId: messageId };
      yield* insertRow(sql, { id: taskId, next: null, enabled: 0, status: "running" }, now);
      yield* sql`
      UPDATE scheduled_tasks
      SET last_run_at = ${now}, pending_outcome_thread_id = ${threadId},
        pending_outcome_message_id = ${messageId}
      WHERE task_id = ${taskId}
    `;
      const ended = yield* Deferred.make<void>();
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            layerScheduleServices,
            layerThreads({
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getThreadEventSequence: () => Effect.succeed(0),
              streamStoredEventsFrom: () => Stream.never,
              getProjectThreadRecords: () =>
                Effect.succeed({
                  runs: [{ ...run, status: "running" }],
                  messages: [{ id: messageId, runId: run.id }],
                  turnItems: [],
                } as never),
              waitForThread: () =>
                Deferred.await(ended).pipe(
                  Effect.as({ run: { ...run, status: "failed" } } as never),
                ),
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const [carried] = (yield* service.list()).tasks;
        assert.equal(carried?.lastRunStatus, "succeeded");
        assert.isTrue(carried?.lastRunInProgress);
        assert.equal(carried?.runCount, 1);
        yield* Deferred.succeed(ended, undefined);
        const outcome = yield* service.subscribeList().pipe(
          Stream.filter(({ tasks }) => tasks[0]?.lastRunInProgress !== true),
          Stream.runHead,
        );
        const [failed] = Option.getOrThrow(outcome).tasks;
        assert.equal(failed?.lastRunStatus, "failed");
        assert.equal(failed?.lastRunError, "The run failed.");
        assert.equal(failed?.runCount, 1);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect.each(["completed", "failed"] as const)(
    "an auto run steered into another turn takes that turn's result (%s)",
    (status) =>
      Effect.gen(function* () {
        const projectId = ProjectId.make("project:test");
        const original = RunId.make("run:queued-occurrence");
        const receiver = RunId.make("run:receiver");
        const originalWait = yield* Deferred.make<void>();
        const joined = yield* Deferred.make<void>();
        const ended = yield* Deferred.make<void>();
        const owner = yield* Ref.make(original);
        const sent = yield* Ref.make("");
        const layer = ScheduledTaskService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              layerScheduleServices,
              layerThreads({
                sendToThread: (input) => {
                  assert.equal(input.mode, "auto");
                  return Ref.set(sent, input.messageId).pipe(
                    Effect.as({ delivery: "queued" } as never),
                  );
                },
                getThreadShell: () => Effect.succeed(threadShell(projectId)),
                getThreadEventSequence: () => Effect.succeed(0),
                streamStoredEventsFrom: () => Stream.never,
                awaitActiveSteerDelivery: () => Effect.void,
                getProjectThreadRecords: () =>
                  Effect.gen(function* () {
                    const runId = yield* Ref.get(owner);
                    return {
                      runs: [
                        runId === original
                          ? { id: original, status: "queued", userMessageId: yield* Ref.get(sent) }
                          : { id: receiver, status: "running", userMessageId: "message:report" },
                      ],
                      messages: [{ id: yield* Ref.get(sent), runId }],
                      turnItems: [],
                    } as never;
                  }),
                waitForThread: (input) =>
                  input.runId === original
                    ? Deferred.succeed(originalWait, undefined).pipe(
                        Effect.andThen(Deferred.await(joined)),
                        Effect.as({ run: { id: original, status: "cancelled" } } as never),
                      )
                    : Deferred.await(ended).pipe(
                        Effect.as({ run: { id: receiver, status } } as never),
                      ),
              }),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const service = yield* ScheduledTaskService.ScheduledTaskService;
          const input: ScheduledTaskUpsertInput = {
            id: ScheduledTaskId.make("task:joined"),
            title: "Joined task",
            prompt: "Review the results",
            enabled: true,
            schedule: { type: "interval", everyMs: 60_000 },
            projectId,
            threadId: ThreadId.make("thread:joined"),
            workspaceStrategy: { type: "root" },
            modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
            runtimeMode: "full-access",
            interactionMode: "default",
          };
          const { task } = yield* service.upsert(input);
          assert.equal(task.sendMode, "auto");
          const dispatched = yield* service.runNow({ id: task.id });
          assert.equal(dispatched.task.lastRunStatus, "succeeded");
          assert.isTrue(dispatched.task.lastRunQueued);
          yield* Deferred.await(originalWait);
          yield* Ref.set(owner, receiver);
          yield* Deferred.succeed(joined, undefined);
          yield* Deferred.succeed(ended, undefined);
          const settled = yield* service.subscribeList().pipe(
            Stream.filter(({ tasks }) => tasks[0]?.lastRunInProgress !== true),
            Stream.runHead,
          );
          const [recorded] = Option.getOrThrow(settled).tasks;
          assert.equal(recorded?.lastRunStatus, status === "completed" ? "succeeded" : "failed");
          assert.equal(recorded?.lastRunError, status === "completed" ? null : "The run failed.");
          assert.equal(recorded?.runCount, 1);
        }).pipe(Effect.provide(layer));
      }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("a scheduled alias resolves again at delivery and honors the task ceiling", () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("project:alias");
      const first = ThreadId.make("thread:alias-first");
      const second = ThreadId.make("thread:alias-second");
      const target = yield* Ref.make(first);
      const partialDelivery = yield* Ref.make<ThreadId | null>(null);
      const sends: Array<ThreadId> = [];
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            layerScheduleServices,
            layerThreads({
              acceptedThreadForCommand: (commandId) =>
                commandId.endsWith(":compact") ? Ref.get(partialDelivery) : Effect.succeed(null),
              getThreadShell: (threadId) =>
                Effect.succeed({
                  projectId,
                  archivedAt: null,
                  deletedAt: null,
                  runtimeMode: threadId === first || threadId === second ? "auto" : "full-access",
                  interactionMode: "default",
                } as never),
              sendToThread: ({ threadId }) =>
                Effect.sync(() => {
                  sends.push(threadId);
                  return {} as never;
                }),
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const alias = ThreadId.make("@coordinator");
        const { task } = yield* service.upsert({
          id: ScheduledTaskId.make("task:alias"),
          title: "Check in",
          prompt: "Check progress",
          enabled: true,
          schedule: { type: "interval", everyMs: 60_000 },
          projectId,
          threadId: alias,
          threadMode: "continue",
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "auto",
          interactionMode: "default",
        });
        assert.equal(task.threadId, alias);
        yield* Ref.set(target, second);
        assert.equal((yield* service.runNow({ id: task.id })).threadId, second);
        assert.deepEqual(sends, [second]);
        yield* TestClock.adjust(1);
        yield* Ref.set(partialDelivery, first);
        assert.equal((yield* service.runNow({ id: task.id })).threadId, first);
        yield* TestClock.adjust(1);
        yield* Ref.set(partialDelivery, null);
        yield* Ref.set(target, ThreadId.make("thread:above-ceiling"));
        const failed = yield* service.runNow({ id: task.id });
        assert.equal(failed.threadId, null);
        assert.equal(failed.task.lastRunStatus, "failed");
        assert.include(failed.task.lastRunError ?? "", "above this task's limits");
        assert.deepEqual(sends, [second, first]);
      }).pipe(
        Effect.provide(
          Layer.merge(
            layer,
            Layer.effect(
              ServerSettingsService,
              Effect.map(ServerSettingsService, (settings) => ({
                ...settings,
                getSettings: Ref.get(target).pipe(
                  Effect.map((threadId) => ({
                    ...DEFAULT_SERVER_SETTINGS,
                    threadAliases: { "@coordinator": threadId },
                  })),
                ),
              })),
            ).pipe(Layer.provide(settingsTest())),
          ),
        ),
      );
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
}
