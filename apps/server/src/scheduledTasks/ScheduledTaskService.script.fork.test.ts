import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { type CommandId, MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { ScheduledTaskUpsertInput } from "@t3tools/contracts/scheduledTask";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import { ClaudeKeepWarm } from "../provider/ClaudeKeepWarm.fork.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import { ServerActivation } from "../serverActivation.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as TaskScripts from "./ScheduledTaskScript.fork.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";

const NOW = Date.parse("2026-11-13T12:00:00.000Z");
const otherProjectThread = ThreadId.make("thread:other-project");
const decodeInput = Schema.decodeUnknownEffect(ScheduledTaskUpsertInput);
const input = {
  commandId: "script-gate",
  title: "Keep warm",
  prompt: "Reply ok.",
  enabled: true,
  schedule: { type: "interval", everyMs: 3_600_000 },
  projectId: "project-script",
  workspaceStrategy: { type: "root" },
  modelSelection: { instanceId: "claudeAgent", model: "claude-haiku-5-5" },
  runtimeMode: "full-access",
  interactionMode: "default",
  script: "return true;",
};

const evaluation = (
  decision: Partial<NonNullable<TaskScripts.ScriptEvaluation["decision"]>> | { error: string },
): TaskScripts.ScriptEvaluation =>
  "error" in decision
    ? {
        outcome: "error",
        decision: null,
        error: decision.error,
        logs: "",
        durationMs: 1,
        contextJson: "{}",
      }
    : {
        outcome: decision.run === false ? "skip" : "run",
        decision: {
          run: decision.run ?? true,
          prompt: decision.prompt ?? null,
          nextRunAtMs: decision.nextRunAtMs ?? null,
          reason: decision.reason ?? null,
          stateJson: decision.stateJson ?? null,
          modelSelection: decision.modelSelection ?? null,
          compact: decision.compact ?? false,
          freshSession: decision.freshSession ?? null,
        },
        error: null,
        logs: "checked\n",
        durationMs: 1,
        contextJson: "{}",
      };

const harness = Effect.gen(function* () {
  const launches = yield* Ref.make<ReadonlyArray<string>>([]);
  const models = yield* Ref.make<ReadonlyArray<ModelSelection | undefined>>([]);
  const sends = yield* Ref.make<ReadonlyArray<string>>([]);
  const runDueWork = yield* Ref.make<Effect.Effect<void>>(Effect.void);
  const beforeQueueRead = yield* Ref.make<Effect.Effect<void>>(Effect.void);
  const unreadSteer = yield* Ref.make(false);
  const sendFails = yield* Ref.make(false);
  const routerHeldRun = yield* Ref.make<RunId | null>(null);
  const heldOccurrence = yield* Ref.make<{
    readonly run: Pick<
      OrchestrationV2Run,
      "id" | "userMessageId" | "status" | "queueHeld" | "waitsForBackgroundWork"
    >;
    readonly message: OrchestrationV2ConversationMessage;
  } | null>(null);
  const aliasTarget = yield* Ref.make(ThreadId.make("thread:alias-first"));
  const receipts = new Map<CommandId, ThreadId>();
  const next = yield* Ref.make<TaskScripts.ScriptEvaluation>(evaluation({}));
  const seen = yield* Ref.make<ReadonlyArray<TaskScripts.ScriptEvaluateInput>>([]);
  const sql = yield* SqlClient.SqlClient;
  // Runs while the "script" runs, as a concurrent edit would.
  const during = yield* Ref.make<string | null>(null);
  const layer = ScheduledTaskService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        NodeCrypto.layer,
        Layer.mock(Scheduler.Scheduler)({
          register: (name, work) =>
            name !== "scheduled-tasks"
              ? Effect.void
              : Effect.context<Effect.Services<typeof work>>().pipe(
                  Effect.flatMap((context) =>
                    Ref.set(runDueWork, work.pipe(Effect.provideContext(context), Effect.ignore)),
                  ),
                ),
        }),
        ManagedPolicy.layerTest(),
        Layer.succeed(ClaudeKeepWarm, {
          ...ClaudeKeepWarm.defaultValue(),
          find: () =>
            Ref.get(routerHeldRun).pipe(
              Effect.map((runId) =>
                runId === null ? null : ({ session: {}, turn: { runId, hold: {} } } as never),
              ),
            ),
        }),
        Layer.mock(ThreadLaunchService.ThreadLaunchService)({
          launch: (launch) =>
            Ref.update(launches, (all) => [...all, launch.initialMessage?.text ?? ""]).pipe(
              Effect.andThen(Ref.update(models, (all) => [...all, launch.modelSelection])),
              Effect.as({ threadId: "thread-script", resumed: false } as never),
            ),
        }),
        Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
          namedProjectsRoot: "/projects",
          isScratchProject: () => Effect.succeed(false),
        }),
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          acceptedThreadForCommand: (commandId) =>
            Effect.sync(() => receipts.get(commandId) ?? null),
          hasUnreadSteer: () => Ref.get(unreadSteer),
          steerQueuedRun: ({ requiredModel }) =>
            Effect.succeed(!requiredModel || requiredModel.model === input.modelSelection.model),
          getThreadRecords: () =>
            // Reads before the script only fill its `ctx.checkOnly`.
            Ref.get(seen).pipe(
              Effect.flatMap((checks) =>
                checks.length === 0
                  ? Effect.void
                  : Effect.flatten(Ref.getAndSet(beforeQueueRead, Effect.void)),
              ),
              Effect.andThen(Ref.get(heldOccurrence)),
              Effect.map(
                (held) =>
                  ({
                    runs: held === null ? [] : [held.run],
                    messages: held === null ? [] : [held.message],
                  }) as never,
              ),
            ),
          getThreadShell: (threadId) =>
            Effect.succeed({
              projectId: threadId === otherProjectThread ? "project-other" : input.projectId,
              archivedAt: null,
              deletedAt: null,
              modelSelection: input.modelSelection,
              runtimeMode: input.runtimeMode,
              interactionMode: input.interactionMode,
            } as never),
          sendToThread: (send) =>
            Ref.get(sendFails).pipe(
              Effect.flatMap((fails) => (fails ? Effect.die("send failed") : Effect.void)),
              Effect.andThen(Effect.sync(() => receipts.set(send.commandId, send.threadId))),
              Effect.andThen(Ref.update(models, (all) => [...all, send.modelSelection])),
              Effect.andThen(
                Ref.update(sends, (all) => [
                  ...all,
                  `${send.freshContext === true ? "fresh" : "continue"} ${send.text}`,
                ]),
              ),
              Effect.as({} as never),
            ),
        }),
        Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed([
            {
              instanceId: "claudeAgent",
              driver: "claudeAgent",
              models: [
                { slug: "claude-haiku-5-5", capabilities: null },
                { slug: "claude-haiku-5-6", capabilities: null },
              ],
            },
          ] as unknown as ReadonlyArray<ServerProvider>),
        }),
        Layer.mock(SecretRequests.SecretRequests)({}),
        Layer.succeed(TaskScripts.ScheduledTaskScripts, {
          evaluate: (scriptInput) =>
            Ref.update(seen, (all) => [...all, scriptInput]).pipe(
              Effect.andThen(Ref.get(during)),
              Effect.andThen((statement) =>
                statement === null ? Effect.void : sql.unsafe(statement).pipe(Effect.orDie),
              ),
              Effect.andThen(Ref.get(next)),
            ),
        }),
      ),
    ),
  );
  return {
    sql,
    aliasTarget,
    launches,
    models,
    sends,
    next,
    seen,
    during,
    runDueWork,
    unreadSteer,
    sendFails,
    routerHeldRun,
    heldOccurrence,
    beforeQueueRead,
    layer: Layer.merge(
      layer,
      Layer.mock(ServerSettingsService)({
        getSettings: Ref.get(aliasTarget).pipe(
          Effect.map((threadId) => ({
            ...DEFAULT_SERVER_SETTINGS,
            threadAliases: { "@coordinator": threadId },
          })),
        ),
      }),
    ),
  };
});

const run = <A, E>(
  body: (
    service: ScheduledTaskService.ScheduledTaskService["Service"],
    test: Effect.Success<typeof harness>,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const test = yield* harness;
    return yield* Effect.gen(function* () {
      return yield* body(yield* ScheduledTaskService.ScheduledTaskService, test);
    }).pipe(Effect.provide(test.layer));
  }).pipe(
    Effect.provideService(ServerActivation, Effect.never),
    Effect.provide(SqlitePersistence.layerMemory),
  );

it.effect("a skipping script records its check and state and moves the next run", () =>
  run((service, { launches, next, seen, runDueWork }) =>
    Effect.gen(function* () {
      const created = yield* service.upsert(yield* decodeInput(input));
      expect(created.task.script).toEqual({ source: "return true;", state: null, lastCheck: null });
      const later = NOW + 3 * 3_600_000;
      yield* Ref.set(
        next,
        evaluation({ run: false, reason: "usage low", nextRunAtMs: later, stateJson: '{"n":1}' }),
      );
      const result = yield* service.runNow({ id: created.task.id });
      expect(result.threadId).toBeNull();
      expect(yield* Ref.get(launches)).toEqual([]);
      expect((yield* Ref.get(seen))[0]).toMatchObject({ trigger: "manual", stateJson: null });
      // First scheduler poll, as on restart, must respect the script's longer deferral.
      yield* Effect.flatten(Ref.get(runDueWork));
      const [task] = (yield* service.list()).tasks;
      expect(task).toMatchObject({
        lastRunStatus: "never",
        runCount: 0,
        nextRunAt: DateTime.formatIso(DateTime.makeUnsafe(later)),
        script: {
          state: '{"n":1}',
          lastCheck: { outcome: "skip", message: "usage low", logs: "checked\n" },
        },
      });
    }),
  ),
);

it.effect("an alias-bound script receives the same resolved thread as its delivery", () =>
  run((service, { aliasTarget, seen }) =>
    Effect.gen(function* () {
      const alias = ThreadId.make("@coordinator");
      const { task } = yield* service.upsert(yield* decodeInput({ ...input, threadId: alias }));
      const accepted = ThreadId.make("thread:alias-delivery");
      yield* Ref.set(aliasTarget, accepted);

      expect((yield* service.runNow({ id: task.id })).threadId).toBe(accepted);
      expect((yield* Ref.get(seen)).map(({ threadId }) => threadId)).toEqual([accepted]);

      // Keep the clock on the same fire key to replay the original command.
      yield* Ref.set(aliasTarget, ThreadId.make("thread:alias-current"));
      const replay = yield* service.runNow({ id: task.id });
      expect(replay).toMatchObject({ threadId: accepted, task: { threadId: alias } });
      expect((yield* Ref.get(seen)).map(({ threadId }) => threadId)).toEqual([accepted, accepted]);
    }),
  ),
);

it.effect("a script test for an alias-bound task uses the current target", () =>
  run((service, { aliasTarget, seen }) =>
    Effect.gen(function* () {
      const alias = ThreadId.make("@coordinator");
      const { task } = yield* service.upsert(yield* decodeInput({ ...input, threadId: alias }));
      const current = ThreadId.make("thread:alias-current");
      yield* Ref.set(aliasTarget, current);

      yield* service.testScript({ id: task.id, source: "return true;" });
      expect((yield* Ref.get(seen)).map(({ threadId }) => threadId)).toEqual([current]);
    }),
  ),
);

it.effect("a script test rejects an alias that moved to another project", () =>
  run((service, { aliasTarget, seen }) =>
    Effect.gen(function* () {
      const { task } = yield* service.upsert(
        yield* decodeInput({ ...input, threadId: "@coordinator" }),
      );
      yield* Ref.set(aliasTarget, otherProjectThread);

      const error = yield* service
        .testScript({ id: task.id, source: "return true;" })
        .pipe(Effect.flip);
      expect(error.message).toBe("That thread belongs to a different project.");
      expect(yield* Ref.get(seen)).toEqual([]);
    }),
  ),
);

it.effect.each([
  { check: "run", unread: true, sends: [] },
  { check: "error", unread: true, sends: [] },
  { check: "skip", unread: false, sends: [] },
  { check: "run", unread: false, sends: ["continue Reply ok."] },
] as const)(
  "checks an auto task again within one turn (check: $check, last prompt unread: $unread)",
  ({ check, unread, sends }) =>
    run((service, test) =>
      Effect.gen(function* () {
        const { task } = yield* service.upsert(
          yield* decodeInput({ ...input, threadId: "thread-bound", sendMode: "auto" }),
        );
        // The turn that received the last prompt is still running.
        yield* test.sql`UPDATE scheduled_tasks SET last_run_status = 'succeeded',
          last_run_at = ${task.createdAt}, run_count = 1,
          pending_outcome_thread_id = 'thread-bound', pending_outcome_message_id = 'pending'
          WHERE task_id = ${task.id}`;
        yield* Ref.set(test.unreadSteer, unread);
        const failed = check === "error";
        // A blocked "run" was not reported: its state is dropped and the task's own time stands.
        const unsent = check === "run" && unread;
        const later = NOW + 3 * 3_600_000;
        const nextRunAt = failed || unsent ? NOW + 2 * 3_600_000 : later;
        yield* Ref.set(
          test.next,
          evaluation(
            failed
              ? { error: "boom" }
              : { run: check === "run", stateJson: '{"n":1}', nextRunAtMs: later },
          ),
        );
        yield* TestClock.adjust("1 hour");
        const checked = yield* service.subscribeList().pipe(
          Stream.filter(
            ({ tasks }) =>
              tasks[0]?.nextRunAt === DateTime.formatIso(DateTime.makeUnsafe(nextRunAt)) &&
              tasks[0].lastRunStatus !== "running",
          ),
          Stream.runHead,
          Effect.forkChild,
        );
        yield* Effect.flatten(Ref.get(test.runDueWork));
        const stored = Option.getOrThrow(yield* Fiber.join(checked)).tasks[0];
        expect(yield* Ref.get(test.seen)).toHaveLength(1);
        expect(yield* Ref.get(test.sends)).toEqual(sends);
        expect(stored).toMatchObject({
          lastRunStatus: failed ? "failed" : "succeeded",
          lastRunError: failed ? "The task script failed: boom" : null,
          runCount: 1 + sends.length,
          script: { state: failed || unsent ? null : '{"n":1}', lastCheck: { outcome: check } },
        });
        if (sends.length === 0) {
          expect(stored?.lastRunAt).toBe(task.createdAt);
          // The earlier delivery stays watched. Only a succeeded row reads as in progress.
          expect(stored?.lastRunInProgress).toBe(failed ? undefined : true);
          expect(
            yield* test.sql`SELECT pending_outcome_message_id FROM scheduled_tasks
              WHERE task_id = ${task.id}`,
          ).toEqual([{ pending_outcome_message_id: "pending" }]);
        }
      }),
    ),
);

it.effect.each([
  { sendMode: "auto", turn: "starting", held: false, sends: [] },
  { sendMode: "auto", turn: "running", held: true, sends: [] },
  { sendMode: "auto", turn: "running", held: false, sends: ["continue Reply ok."] },
  { sendMode: "queue", turn: "running", held: true, sends: ["continue Reply ok."] },
] as const)(
  "decides whether to send again while the last turn is $turn (mode: $sendMode, router-held: $held)",
  ({ sendMode, turn, held, sends }) =>
    run((service, test) =>
      Effect.gen(function* () {
        const { task } = yield* service.upsert(
          yield* decodeInput({ ...input, threadId: "thread-bound", sendMode }),
        );
        const messageId = MessageId.make("message:last-occurrence");
        const runId = RunId.make("run:last-occurrence");
        yield* Ref.set(test.heldOccurrence, {
          run: { id: runId, status: turn, userMessageId: messageId } as OrchestrationV2Run,
          message: {
            id: messageId,
            scheduledTaskId: task.id,
          } as OrchestrationV2ConversationMessage,
        });
        if (held) yield* Ref.set(test.routerHeldRun, runId);
        yield* TestClock.adjust("1 hour");
        const checked = yield* service.subscribeList().pipe(
          Stream.filter(
            ({ tasks }) =>
              tasks[0]?.nextRunAt !== task.nextRunAt && tasks[0]?.lastRunStatus !== "running",
          ),
          Stream.runHead,
          Effect.forkChild,
        );
        yield* Effect.flatten(Ref.get(test.runDueWork));
        yield* Fiber.join(checked);
        expect(yield* Ref.get(test.sends)).toEqual(sends);
      }),
    ),
);

it.effect.each(["unchanged", "edited during lookup"] as const)(
  "checks a recurring task while its previous occurrence is held (%s)",
  (revision) =>
    run((service, test) =>
      Effect.gen(function* () {
        const { task } = yield* service.upsert(
          yield* decodeInput({ ...input, threadId: "thread-bound" }),
        );
        const messageId = MessageId.make("message:held-occurrence");
        yield* Ref.set(test.heldOccurrence, {
          run: {
            id: RunId.make("run:held-occurrence"),
            status: "queued",
            queueHeld: true,
            userMessageId: messageId,
          } as OrchestrationV2Run,
          message: {
            id: messageId,
            scheduledTaskId: task.id,
          } as OrchestrationV2ConversationMessage,
        });
        yield* Ref.set(
          test.next,
          evaluation({ stateJson: '{"checked":true}', nextRunAtMs: NOW + 3 * 3_600_000 }),
        );
        // Due runs are forked, so the test awaits the edit before it reads the stored task.
        const edited = yield* Deferred.make<void>();
        if (revision === "edited during lookup") {
          yield* Ref.set(
            test.beforeQueueRead,
            Effect.gen(function* () {
              yield* TestClock.adjust("1 millis");
              const saved = yield* service.upsert(
                yield* decodeInput({
                  ...input,
                  id: task.id,
                  threadId: "thread-bound",
                  script: "return false;",
                }),
              );
              expect(saved.task.nextRunAt).toBe(task.nextRunAt);
            }).pipe(
              Effect.orDie,
              Effect.exit,
              Effect.flatMap((exit) => Deferred.done(edited, exit)),
            ),
          );
        }
        yield* TestClock.adjust("1 hour");
        yield* Effect.flatten(Ref.get(test.runDueWork));
        if (revision === "edited during lookup") yield* Deferred.await(edited);
        expect(yield* Ref.get(test.seen)).toHaveLength(1);
        expect(yield* Ref.get(test.sends)).toEqual([]);
        const stored = (yield* service.list()).tasks[0];
        if (revision === "edited during lookup") {
          expect(stored).toMatchObject({
            nextRunAt: task.nextRunAt,
            lastRunError: null,
            script: { source: "return false;" },
          });
          return;
        }
        expect(stored).toMatchObject({
          lastRunError: expect.stringContaining("held in the thread queue"),
          nextRunAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + 2 * 3_600_000)),
          script: { state: null, lastCheck: { outcome: "run" } },
        });
      }),
    ),
);

const dueRun = (
  service: ScheduledTaskService.ScheduledTaskService["Service"],
  test: Effect.Success<typeof harness>,
) =>
  Effect.gen(function* () {
    yield* TestClock.adjust("1 hour");
    const before = (yield* service.list()).tasks[0]?.nextRunAt;
    const finished = yield* service.subscribeList().pipe(
      Stream.filter(
        ({ tasks }) => tasks[0]?.nextRunAt !== before && tasks[0]?.lastRunStatus !== "running",
      ),
      Stream.runHead,
      Effect.forkChild,
    );
    yield* Effect.flatten(Ref.get(test.runDueWork));
    return Option.getOrThrow(yield* Fiber.join(finished)).tasks[0];
  });

it.effect("an item found while the last delivery is open is reported once that ends", () =>
  run((service, test) =>
    Effect.gen(function* () {
      const { task } = yield* service.upsert(
        yield* decodeInput({ ...input, threadId: "thread-bound", sendMode: "auto" }),
      );
      yield* test.sql`UPDATE scheduled_tasks SET last_run_status = 'succeeded',
        last_run_at = ${task.createdAt}, run_count = 1,
        pending_outcome_thread_id = 'thread-bound', pending_outcome_message_id = 'pending'
        WHERE task_id = ${task.id}`;
      yield* Ref.set(test.unreadSteer, true);
      const later = NOW + 10 * 3_600_000;
      yield* Ref.set(
        test.next,
        evaluation({ prompt: "Item 5 failed.", stateJson: '{"seen":5}', nextRunAtMs: later }),
      );
      expect(yield* dueRun(service, test)).toMatchObject({
        nextRunAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + 2 * 3_600_000)),
        script: { state: null },
      });
      expect(yield* Ref.get(test.sends)).toEqual([]);

      yield* Ref.set(test.unreadSteer, false);
      expect(yield* dueRun(service, test)).toMatchObject({
        nextRunAt: DateTime.formatIso(DateTime.makeUnsafe(later)),
        script: { state: '{"seen":5}' },
      });
      expect(yield* Ref.get(test.sends)).toEqual(["continue Item 5 failed."]);
      expect(yield* Ref.get(test.seen)).toMatchObject([
        { checkOnly: true, stateJson: null },
        { checkOnly: false, stateJson: null },
      ]);
    }),
  ),
);

it.effect.each([
  { waiting: "Item 5 failed.", state: '{"seen":5}', hours: 10 },
  { waiting: "Item 4 failed.", state: null, hours: 2 },
  { waiting: "Item 5 failed.", parked: true, state: null, hours: 2 },
  {
    waiting: "Item 5 failed.",
    modelSelection: input.modelSelection as ModelSelection,
    state: '{"seen":5}',
    hours: 10,
  },
  { waiting: "Item 5 failed.", compact: true, state: null, hours: 2 },
  {
    waiting: "Item 5 failed.",
    modelSelection: { instanceId: "codex" as never, model: "gpt-6-luna" },
    state: null,
    hours: 2,
  },
])(
  "steering the waiting copy saves state only for a matching delivery ($#)",
  ({ waiting, state, hours, parked, ...requirements }) =>
    run((service, test) =>
      Effect.gen(function* () {
        const { task } = yield* service.upsert(
          yield* decodeInput({ ...input, threadId: "thread-bound", sendMode: "auto" }),
        );
        const messageId = MessageId.make("message:waiting");
        yield* Ref.set(test.heldOccurrence, {
          run: {
            id: RunId.make("run:waiting"),
            ...(parked
              ? {
                  waitsForBackgroundWork: {
                    reason: "claude_replacement",
                    afterRunId: RunId.make("run:waiting"),
                    work: ["shell"],
                  },
                }
              : {}),
            status: "queued",
            userMessageId: messageId,
          },
          message: {
            id: messageId,
            scheduledTaskId: task.id,
            text: waiting,
            attachments: [],
          } as unknown as OrchestrationV2ConversationMessage,
        });
        yield* Ref.set(
          test.next,
          evaluation({
            ...requirements,
            prompt: "Item 5 failed.",
            stateJson: '{"seen":5}',
            nextRunAtMs: NOW + 10 * 3_600_000,
          }),
        );
        expect(yield* dueRun(service, test)).toMatchObject({
          nextRunAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + hours * 3_600_000)),
          script: { state },
        });
        expect(yield* Ref.get(test.sends)).toEqual([]);
      }),
    ),
);

it.effect("a run whose message could not be sent keeps the script's old state", () =>
  run((service, test) =>
    Effect.gen(function* () {
      const { task } = yield* service.upsert(
        yield* decodeInput({ ...input, threadId: "thread-bound" }),
      );
      yield* Ref.set(test.sendFails, true);
      yield* Ref.set(
        test.next,
        evaluation({ stateJson: '{"seen":5}', nextRunAtMs: NOW + 10 * 3_600_000 }),
      );
      yield* service.runNow({ id: task.id });
      expect((yield* service.list()).tasks[0]).toMatchObject({
        lastRunStatus: "failed",
        nextRunAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + 3_600_000)),
        script: { state: null, lastCheck: { outcome: "run" } },
      });
    }),
  ),
);

it.effect("a running script can replace the prompt and the next run time", () =>
  run((service, { launches, next }) =>
    Effect.gen(function* () {
      const created = yield* service.upsert(yield* decodeInput(input));
      const later = NOW + 50 * 60_000;
      yield* Ref.set(next, evaluation({ prompt: "Still there?", nextRunAtMs: later }));
      const result = yield* service.runNow({ id: created.task.id });
      expect(yield* Ref.get(launches)).toEqual(["Still there?"]);
      expect(result.task).toMatchObject({
        lastRunStatus: "succeeded",
        runCount: 1,
        nextRunAt: DateTime.formatIso(DateTime.makeUnsafe(later)),
      });
    }),
  ),
);

it.effect("a script's model runs this run only and leaves the stored model", () =>
  run((service, { models, next, seen }) =>
    Effect.gen(function* () {
      const codex: ModelSelection = { instanceId: "codex" as never, model: "gpt-6-luna" };
      yield* Ref.set(next, evaluation({ modelSelection: codex }));
      const created = yield* service.upsert(yield* decodeInput(input));
      const result = yield* service.runNow({ id: created.task.id });
      expect(result.task.modelSelection).toEqual(input.modelSelection);
      expect((yield* Ref.get(seen))[0]?.modelSelection).toEqual(input.modelSelection);

      // A bound thread takes the script's model the way it takes a composer switch.
      const bound = yield* service.upsert(
        yield* decodeInput({ ...input, commandId: "script-bound", threadId: "thread-bound" }),
      );
      yield* service.runNow({ id: bound.task.id });
      yield* Ref.set(next, evaluation({}));
      yield* service.runNow({ id: bound.task.id });
      expect(yield* Ref.get(models)).toEqual([codex, codex, undefined]);
    }),
  ),
);

it.effect("a script can compact or reset a bound thread's session for one run", () =>
  run((service, { next, sends }) =>
    Effect.gen(function* () {
      const fresh = yield* service.upsert(
        yield* decodeInput({ ...input, threadId: "thread-bound", threadMode: "fresh_session" }),
      );
      yield* service.runNow({ id: fresh.task.id });
      yield* Ref.set(next, evaluation({ freshSession: false, compact: true }));
      yield* service.runNow({ id: fresh.task.id });
      // A fresh session has nothing to compact.
      yield* Ref.set(next, evaluation({ freshSession: true, compact: true }));
      yield* service.runNow({ id: fresh.task.id });
      // Compaction is its own turn before the prompt, so one that does nothing can't hold it.
      expect(yield* Ref.get(sends)).toEqual([
        "fresh Reply ok.",
        "continue /compact",
        "continue Reply ok.",
        "fresh Reply ok.",
      ]);
    }),
  ),
);

it.effect("a script's model wins the run while following still moves the stored model", () =>
  run((service, { models, next }) =>
    Effect.gen(function* () {
      const codex: ModelSelection = { instanceId: "codex" as never, model: "gpt-6-luna" };
      yield* Ref.set(next, evaluation({ modelSelection: codex }));
      const created = yield* service.upsert(
        yield* decodeInput({ ...input, followLatestModel: true }),
      );
      const result = yield* service.runNow({ id: created.task.id });
      expect(yield* Ref.get(models)).toEqual([codex]);
      expect(result.task.modelSelection).toEqual({
        instanceId: "claudeAgent",
        model: "claude-haiku-5-6",
      });
    }),
  ),
);

it.effect("a failing script fails the run without dispatching it or saving state", () =>
  run((service, { launches, next }) =>
    Effect.gen(function* () {
      const created = yield* service.upsert(yield* decodeInput(input));
      yield* Ref.set(next, evaluation({ error: "boom" }));
      yield* service.runNow({ id: created.task.id });
      expect(yield* Ref.get(launches)).toEqual([]);
      expect((yield* service.list()).tasks[0]).toMatchObject({
        lastRunStatus: "failed",
        lastRunError: "The task script failed: boom",
        script: { state: null, lastCheck: { outcome: "error", message: "boom" } },
      });
    }),
  ),
);

it.effect("a skip reports this check separately from the previous failure", () =>
  run((service, { during, launches, next }) =>
    Effect.gen(function* () {
      const { task } = yield* service.upsert(yield* decodeInput(input));
      yield* Ref.set(next, evaluation({ error: "boom" }));
      const failed = yield* service.runNow({ id: task.id });
      yield* Ref.set(next, evaluation({ run: false, reason: "usage low" }));
      // An edit while the script runs keeps this check from being saved.
      yield* Ref.set(during, "UPDATE fork_scheduled_task_scripts SET source = 'edited'");
      const skipped = yield* service.runNow({ id: task.id });
      expect(skipped).toMatchObject({
        threadId: null,
        scriptCheck: { outcome: "skip", message: "usage low" },
        task: {
          lastRunStatus: "failed",
          lastRunError: "The task script failed: boom",
          runCount: failed.task.runCount,
          script: { lastCheck: { outcome: "error" } },
        },
      });
      expect(yield* Ref.get(launches)).toEqual([]);
    }),
  ),
);

it.effect("saves keep, reset or remove a script, and deleting the task removes it", () =>
  run((service, { next }) =>
    Effect.gen(function* () {
      const created = yield* service.upsert(yield* decodeInput(input));
      const id = created.task.id;
      yield* Ref.set(next, evaluation({ run: false, stateJson: '{"seen":true}' }));
      yield* service.runNow({ id });
      const { script: _script, ...withoutScript } = input;
      const kept = yield* service.upsert(
        yield* decodeInput({ ...withoutScript, id, title: "Renamed" }),
      );
      expect(kept.task.script).toMatchObject({ source: "return true;", state: '{"seen":true}' });
      const edited = yield* service.upsert(
        yield* decodeInput({ ...withoutScript, id, script: "return false;" }),
      );
      expect(edited.task.script).toMatchObject({ source: "return false;", state: '{"seen":true}' });
      const reset = yield* service.upsert(
        yield* decodeInput({ ...withoutScript, id, resetScriptState: true }),
      );
      expect(reset.task.script).toMatchObject({ source: "return false;", state: null });
      const removed = yield* service.upsert(
        yield* decodeInput({ ...withoutScript, id, script: null }),
      );
      expect(removed.task.script).toBeUndefined();

      yield* service.upsert(yield* decodeInput({ ...input, id }));
      yield* service.delete({ id });
      const recreated = yield* service.upsert(yield* decodeInput({ ...withoutScript, id }));
      expect(recreated.task.script).toBeUndefined();
    }),
  ),
);

it.effect("an edit while the script runs stops that run", () =>
  run((service, { launches, during, next }) =>
    Effect.gen(function* () {
      const created = yield* service.upsert(yield* decodeInput(input));
      yield* Ref.set(next, evaluation({ stateJson: '{"n":1}' }));
      yield* Ref.set(
        during,
        "UPDATE scheduled_tasks SET title = 'Edited', updated_at = '2026-11-13T12:00:01.000Z'",
      );
      const error = yield* service.runNow({ id: created.task.id }).pipe(Effect.flip);
      expect(error.message).toBe("The task changed while its script ran.");
      expect(yield* Ref.get(launches)).toEqual([]);
      expect((yield* service.list()).tasks[0]).toMatchObject({
        title: "Edited",
        runCount: 0,
        script: { state: null },
      });
    }),
  ),
);

it.effect.each([
  { outcome: "skip", label: "saved", initial: '{"n":1}' },
  { outcome: "skip", label: "empty", initial: null },
  { outcome: "run", label: "empty", initial: null },
])("a late $outcome does not save after Reset state of $label state", ({ outcome, initial }) =>
  run((service, { next, during }) =>
    Effect.gen(function* () {
      const created = yield* service.upsert(yield* decodeInput(input));
      if (initial !== null) {
        yield* Ref.set(next, evaluation({ run: false, stateJson: initial }));
        yield* service.runNow({ id: created.task.id });
      }
      // What a save with resetScriptState does to the row.
      yield* Ref.set(
        during,
        "UPDATE fork_scheduled_task_scripts SET state_json = NULL, state_version = state_version + 1",
      );
      yield* Ref.set(next, evaluation({ run: outcome === "run", stateJson: '{"n":2}' }));
      yield* service.runNow({ id: created.task.id });
      expect((yield* service.list()).tasks[0]?.script).toMatchObject({
        state: null,
        lastCheck: { outcome },
      });
    }),
  ),
);
