import type { ScheduleFixtures } from "./ScheduledTaskService.schedule.fork.test.ts";
import { layerTest as layerRuntime } from "../orchestration-v2/ThreadStop.fork.testkit.ts";
import { expect, it } from "@effect/vitest";
import {
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  RunId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";

export function runScheduledTaskServiceScheduleForkSuite({
  captureSchedulePoll,
  decodeUpsertInput,
  layerScheduleTest,
}: ScheduleFixtures) {
  it.effect("recalculates zone edits, preserves omitted zones and clears explicit null", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(
        DateTime.toEpochMillis(DateTime.makeUnsafe("2026-03-08T03:00:00.000Z")),
      );
      const layerDependencies = layerScheduleTest;
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const input = yield* decodeUpsertInput({
          title: "Dailies",
          prompt: "Claim daily rewards.",
          enabled: true,
          schedule: { type: "fixed_time", timeOfDay: "04:00", timeZone: "UTC" },
          projectId: "project-time-zone",
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: "codex", model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        const created = (yield* service.upsert(input)).task;
        expect(created.nextRunAt).toBe("2026-03-08T04:00:00.000Z");
        const changed = (yield* service.upsert({
          ...input,
          id: created.id,
          schedule: { type: "fixed_time", timeOfDay: "04:00", timeZone: "America/Toronto" },
        })).task;
        expect(changed.nextRunAt).toBe("2026-03-08T08:00:00.000Z");
        const legacyEdit = (yield* service.upsert({
          ...input,
          id: created.id,
          title: "Edited on old mobile",
          schedule: { type: "fixed_time", timeOfDay: "04:00" },
        })).task;
        expect(legacyEdit.schedule).toEqual(changed.schedule);
        expect(legacyEdit.nextRunAt).toBe(changed.nextRunAt);
        expect((yield* service.list()).tasks[0]?.schedule).toEqual(changed.schedule);
        const changedTime = (yield* service.upsert({
          ...input,
          id: created.id,
          schedule: { type: "fixed_time", timeOfDay: "05:00" },
        })).task;
        expect(changedTime.schedule).toEqual({
          type: "fixed_time",
          timeOfDay: "05:00",
          timeZone: "America/Toronto",
        });
        expect(changedTime.nextRunAt).toBe("2026-03-08T09:00:00.000Z");
        for (const timeZone of ["Not/AZone", "+05:00"]) {
          const invalidSchedule = { type: "fixed_time", timeOfDay: "04:00", timeZone } as const;
          const failure = yield* service
            .upsert({ ...input, schedule: invalidSchedule })
            .pipe(Effect.flip);
          expect(failure.message).toBe("Schedule time zone must be an IANA name such as UTC.");
          const editFailure = yield* service
            .upsert({
              ...input,
              id: created.id,
              schedule: invalidSchedule,
            })
            .pipe(Effect.flip);
          expect(editFailure.message).toBe(failure.message);
        }
        expect((yield* service.list()).tasks).toEqual([changedTime]);
        const localSchedule = { type: "fixed_time", timeOfDay: "05:00" } as const;
        const localTask = (yield* service.upsert({ ...input, schedule: localSchedule })).task;
        const clearInput = yield* decodeUpsertInput({
          ...input,
          id: created.id,
          schedule: { ...localSchedule, timeZone: null },
        });
        const cleared = (yield* service.upsert(clearInput)).task;
        expect(cleared.schedule).toEqual(localSchedule);
        expect(cleared.schedule).not.toHaveProperty("timeZone");
        expect(cleared.nextRunAt).toBe(localTask.nextRunAt);
        expect(
          (yield* service.list()).tasks.find((task) => task.id === created.id)?.schedule,
        ).toEqual(localSchedule);
        const createdLocal = (yield* service.upsert({ ...input, schedule: clearInput.schedule }))
          .task;
        expect(createdLocal.schedule).toEqual(localSchedule);
        expect(createdLocal.nextRunAt).toBe(localTask.nextRunAt);
      }).pipe(Effect.provide(ScheduledTaskService.layer.pipe(Layer.provide(layerDependencies))));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("skips overdue Auto intervals after a held occurrence settles", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-07-01T09:00:00.000Z"));
      const runDueWork = yield* Ref.make<Effect.Effect<void>>(Effect.void);
      const tick = Effect.flatten(Ref.get(runDueWork));
      const held = yield* Deferred.make<void>();
      const settled = yield* Deferred.make<OrchestrationV2Run>();
      const occurrences = yield* Ref.make<
        ReadonlyArray<{ run: OrchestrationV2Run; message: OrchestrationV2ConversationMessage }>
      >([]);

      const threadsLayer = Layer.effect(
        ThreadManagementService.ThreadManagementService,
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService.ThreadManagementService;
          return ThreadManagementService.ThreadManagementService.of({
            ...threads,
            getThreadShell: () =>
              Effect.succeed({
                projectId: "project-auto",
                deletedAt: null,
                archivedAt: null,
              } as never),
            sendToThread: (input) =>
              Effect.gen(function* () {
                expect(input.mode).toBe("auto");
                const run = {
                  id: RunId.make("run:" + input.messageId),
                  status: "queued",
                  queueHeld: true,
                  userMessageId: input.messageId,
                } as OrchestrationV2Run;
                const message = {
                  id: input.messageId,
                  runId: run.id,
                  scheduledTaskId: input.scheduledTaskId,
                } as OrchestrationV2ConversationMessage;
                yield* Ref.update(occurrences, (current) => [...current, { run, message }]);
                return {
                  delivery: "queued",
                  run,
                  message,
                } as ThreadManagementService.ThreadManagementSendResult;
              }),
            getThreadRecords: () =>
              Ref.get(occurrences).pipe(
                Effect.map((current) => ({ runs: current.map(({ run }) => run) }) as never),
              ),
            getProjectThreadRecords: (_thread, _fields, filter) =>
              Ref.get(occurrences).pipe(
                Effect.map(
                  (current) =>
                    ({
                      messages: current
                        .map(({ message }) => message)
                        .filter((message) => filter?.messageIds?.includes(message.id)),
                    }) as never,
                ),
              ),
            waitForThread: ({ runId }) =>
              Effect.gen(function* () {
                yield* Deferred.succeed(held, undefined);
                const run = yield* Deferred.await(settled);
                if (run.id !== runId) return yield* Effect.never;
                return { run } as never;
              }),
          });
        }),
      ).pipe(Layer.provide(layerRuntime));
      const layerDependencies = Layer.mergeAll(
        layerScheduleTest,
        captureSchedulePoll(runDueWork),
        threadsLayer,
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const { task } = yield* service.upsert(
          yield* decodeUpsertInput({
            id: "scheduled-task:held-auto",
            title: "Check progress",
            prompt: "Check progress",
            enabled: true,
            delivery: "auto",
            schedule: { type: "interval", everyMs: 60_000 },
            projectId: "project-auto",
            threadId: "thread:auto",
            workspaceStrategy: { type: "root" },
            modelSelection: { instanceId: "codex", model: "gpt-5.4" },
            runtimeMode: "full-access",
            interactionMode: "default",
          }),
        );

        yield* TestClock.adjust("1 minute");
        yield* tick;
        yield* Deferred.await(held);
        const [first] = yield* Ref.get(occurrences);
        expect(first?.run.queueHeld).toBe(true);
        for (let interval = 0; interval < 3; interval++) {
          yield* TestClock.adjust("1 minute");
          yield* tick;
        }
        expect(yield* Ref.get(occurrences)).toHaveLength(1);
        expect((yield* service.list()).tasks[0]?.lastRunStatus).toBe("running");

        const completed: OrchestrationV2Run = {
          ...first!.run,
          status: "completed",
          queueHeld: false,
        };
        yield* Ref.set(occurrences, [{ run: completed, message: first!.message }]);
        yield* Deferred.succeed(settled, completed);
        const outcome = yield* service.subscribeList().pipe(
          Stream.flatMap(({ tasks }) => Stream.fromIterable(tasks)),
          Stream.filter((row) => row.id === task.id && row.lastRunStatus === "succeeded"),
          Stream.runHead,
        );

        yield* tick;
        expect(yield* Ref.get(occurrences)).toHaveLength(1);
        expect(Option.getOrThrow(outcome).nextRunAt).toBe("2026-07-01T09:05:00.000Z");
        yield* TestClock.adjust("59 seconds");
        yield* tick;
        expect(yield* Ref.get(occurrences)).toHaveLength(1);
        yield* TestClock.adjust("1 second");
        yield* tick;
        expect(yield* Ref.get(occurrences)).toHaveLength(2);
      }).pipe(Effect.provide(ScheduledTaskService.layer.pipe(Layer.provide(layerDependencies))));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
}
