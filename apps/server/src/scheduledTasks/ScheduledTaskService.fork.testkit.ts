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
function layerReceipts(handlers: Partial<EffectOutbox.EffectOutboxV2["Service"]>) {
  return Layer.effect(
    EffectOutbox.EffectOutboxV2,
    Effect.map(EffectOutbox.EffectOutboxV2, (outbox) => ({ ...outbox, ...handlers })),
  ).pipe(Layer.provide(EffectOutbox.layer));
}

import { assert, it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ScheduledTaskId,
  type ScheduledTaskUpsertInput,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import * as Deferred from "effect/Deferred";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";

export function runScheduledTaskServiceForkSuite({
  insertRow,
  threadShell,
  layerScheduleServices,
}: DeliveryFixtures) {
  it.effect("recovers an accepted Auto occurrence before releasing its task", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = "2026-09-09T12:00:00.000Z";
      const taskId = "task:pending-auto";
      const threadId = ThreadId.make("thread:pending-auto");
      const projectId = ProjectId.make("project:pending-auto");
      const messageId = MessageId.make("scheduled-task-message:pending-auto");
      const runId = RunId.make("run:pending-auto");
      yield* insertRow(sql, { id: taskId, next: null, enabled: 0, status: "running" }, now);
      yield* sql`
      UPDATE scheduled_tasks
      SET last_run_at = ${now}, pending_outcome_thread_id = ${threadId},
        pending_outcome_message_id = ${messageId}
      WHERE task_id = ${taskId}
    `;
      const watching = yield* Deferred.make<void>();
      const complete = yield* Deferred.make<void>();
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            layerScheduleServices,
            layerThreads({
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getProjectThreadRecords: () => Effect.succeed({ messages: [{ runId }] } as never),
              waitForThread: (input) => {
                assert.equal(input.runId, runId);
                return Deferred.succeed(watching, undefined).pipe(
                  Effect.andThen(Deferred.await(complete)),
                  Effect.as({
                    run: { id: runId, userMessageId: messageId, status: "completed" },
                  } as never),
                );
              },
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        yield* Deferred.await(watching);
        const [running] = (yield* service.list()).tasks;
        assert.equal(running?.lastRunStatus, "running");
        assert.equal(running?.runCount, 0);
        yield* Deferred.succeed(complete, undefined);
        const outcome = yield* service.subscribeList().pipe(
          Stream.filter(({ tasks }) => tasks[0]?.lastRunStatus === "succeeded"),
          Stream.runHead,
        );
        const [succeeded] = Option.getOrThrow(outcome).tasks;
        assert.equal(succeeded?.runCount, 1);
        const [row] = yield* sql<{ pending_outcome_message_id: string | null }>`
        SELECT pending_outcome_message_id FROM scheduled_tasks WHERE task_id = ${taskId}
      `;
        assert.isNull(row?.pending_outcome_message_id);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect.each([
    { status: "completed", label: "batch completes", steerRejected: false },
    { status: "failed", label: "batch fails", steerRejected: false },
    { status: "completed", label: "steer rejected by a completed turn", steerRejected: true },
  ] as const)("a joined Auto occurrence settles after its $label", ({ status, steerRejected }) =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("project:test");
      const original = RunId.make("run:queued-occurrence");
      const receiver = RunId.make("run:batch");
      const originalWait = yield* Deferred.make<void>();
      const joined = yield* Deferred.make<void>();
      const ended = yield* Deferred.make<void>();
      const waitingForReceipt = yield* Deferred.make<void>();
      const receiptFailed = yield* Deferred.make<void>();
      const owner = yield* Ref.make(original);
      const layer = ScheduledTaskService.layerWithOutbox.pipe(
        Layer.provide(
          Layer.mergeAll(
            layerScheduleServices,
            layerReceipts({
              latestSteer: () =>
                Deferred.isDone(receiptFailed).pipe(
                  Effect.map((failed) =>
                    steerRejected
                      ? Option.some({
                          id: "effect:scheduled-steer",
                          status: failed ? "failed" : "pending",
                          lastError: "The provider rejected the steer.",
                        } as never)
                      : Option.none(),
                  ),
                ),
              awaitSettled: () =>
                Deferred.succeed(waitingForReceipt, undefined).pipe(
                  Effect.andThen(Deferred.await(receiptFailed)),
                ),
            }),
            layerThreads({
              sendToThread: (input) =>
                Effect.sync(() => {
                  assert.equal(input.mode, "auto");
                  return {} as never;
                }),
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getProjectThreadRecords: () =>
                Ref.get(owner).pipe(
                  Effect.map((runId) => ({ messages: [{ runId }], turnItems: [] }) as never),
                ),
              waitForThread: (input) =>
                input.runId === original
                  ? Deferred.succeed(originalWait, undefined).pipe(
                      Effect.andThen(Deferred.await(joined)),
                      Effect.as({ run: { id: original, status: "cancelled" } } as never),
                    )
                  : Effect.gen(function* () {
                      assert.equal(input.runId, receiver);
                      yield* Deferred.await(ended);
                      return { run: { id: receiver, status } } as never;
                    }),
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
        assert.equal(task.delivery, "auto");
        if (status === "completed" && !steerRejected) {
          const legacy = { ...input, id: ScheduledTaskId.make("task:legacy-queue") };
          yield* service.upsert(legacy);
          const sql = yield* SqlClient.SqlClient;
          yield* sql`
            UPDATE scheduled_tasks
            SET model_selection_json = json_remove(model_selection_json, '$.delivery')
            WHERE task_id = ${legacy.id}
          `;
          assert.equal((yield* service.upsert(legacy)).task.delivery, "queue");
        }
        const dispatched = yield* service.runNow({ id: task.id });
        assert.equal(dispatched.task.lastRunStatus, "running");
        yield* Deferred.await(originalWait);
        yield* Ref.set(owner, receiver);
        yield* Deferred.succeed(joined, undefined);
        const settled = yield* service.subscribeList().pipe(
          Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
          Stream.filter((current) => current?.lastRunStatus !== "running"),
          Stream.runHead,
          Effect.forkChild,
        );
        yield* Deferred.succeed(ended, undefined);
        if (steerRejected) {
          yield* Deferred.await(waitingForReceipt);
          assert.equal((yield* service.list()).tasks[0]?.lastRunStatus, "running");
          yield* Deferred.succeed(receiptFailed, undefined);
        }
        const recorded = Option.getOrThrow(yield* Fiber.join(settled));
        assert.equal(
          recorded?.lastRunStatus,
          status === "completed" && !steerRejected ? "succeeded" : "failed",
        );
        assert.equal(
          recorded?.lastRunError,
          steerRejected
            ? "The provider rejected the steer."
            : status === "completed"
              ? null
              : "The run failed.",
        );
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
