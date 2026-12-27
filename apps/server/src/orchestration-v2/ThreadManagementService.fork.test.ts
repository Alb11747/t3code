import { expect, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderTurnId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Run,
  OrchestrationV2StoredEvent,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as Deferred from "effect/Deferred";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import { ROUTER_WORK_QUOTA_PAUSE } from "./RouterQuotaPause.fork.ts";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import * as Logger from "effect/Logger";
import * as References from "effect/References";
import { ClaudeKeepWarm } from "../provider/ClaudeKeepWarm.fork.ts";

import { layerTest as layerRuntime } from "./ThreadStop.fork.testkit.ts";

function layerWithEvents(input: Partial<Orchestrator.OrchestratorV2["Service"]>) {
  return Layer.effect(
    Orchestrator.OrchestratorV2,
    Effect.map(Orchestrator.OrchestratorV2, (original) => ({ ...original, ...input })),
  );
}

it.effect.each([
  {
    name: "parks an automatic send to a router-held Claude turn for its tool boundary",
    options: {},
    parks: true,
  },
  {
    name: "queues a scheduled automatic send behind a router-held Claude turn",
    options: { scheduledTaskId: ScheduledTaskId.make("scheduled-task:router-hold") },
    parks: false,
  },
])("$name", ({ options, parks }) => {
  const projectId = ProjectId.make("project:thread-management:router-hold");
  const threadId = ThreadId.make("thread:thread-management:router-hold");
  const runId = RunId.make("run:thread-management:router-hold");
  const queuedRunId = RunId.make("run:thread-management:followup");
  const messageId = MessageId.make("message:thread-management:followup");
  const commandId = CommandId.make("command:thread-management:followup");
  const providerTurnId = ProviderTurnId.make("provider-turn:router-hold");
  const activeAttemptId = "attempt:thread-management:router-hold";
  const active = {
    id: runId,
    modelSelection: { instanceId: ProviderInstanceId.make("claudeAgent"), model: "test" },
    ordinal: 1,
    status: "running",
    activeAttemptId,
    providerThreadId: "provider-thread:router-hold",
    providerInstanceId: ProviderInstanceId.make("claudeAgent"),
  };
  const heldTurn = {
    threadId,
    runId,
    providerTurnId,
    session: "native-claude",
    hold: {
      resetAt: "2026-11-22T04:00:00Z",
      releaseAt: "2026-11-22T03:40:00Z",
      released: false,
    },
  };
  const session = {
    turn: Effect.succeed(heldTurn),
    show: () => Effect.void,
    restore: () => Effect.void,
    pause: () => Effect.void,
  };
  const dispatched: OrchestrationV2ServerCommand[] = [];
  const diagnostics: Readonly<Record<string, unknown>>[] = [];
  const layerTest = Layer.fresh(ThreadManagementService.layer).pipe(
    Layer.provide(
      Layer.succeed(ClaudeKeepWarm, {
        ...ClaudeKeepWarm.defaultValue(),
        find: () => Effect.succeed({ session, turn: heldTurn }),
      }),
    ),

    Layer.provide(
      layerWithEvents({
        getThreadRecords: () =>
          Effect.sync(
            () =>
              ({
                thread: {
                  id: threadId,
                  projectId,
                  deletedAt: null,
                  archivedAt: null,
                  modelSelection: {
                    instanceId: ProviderInstanceId.make("claudeAgent"),
                    model: "test",
                  },
                },
                runs:
                  dispatched.length === 0
                    ? [active]
                    : [active, { id: queuedRunId, ordinal: 2, status: "queued" }],
                providerTurns: [
                  { id: providerTurnId, runAttemptId: activeAttemptId, status: "running" },
                ],
                messages: dispatched.length === 0 ? [] : [{ id: messageId, runId: queuedRunId }],
                turnItems: [],
                runtimeRequests: [],
                providerThreads: [
                  {
                    id: active.providerThreadId,
                    providerSessionId: "provider-session:router-hold",
                  },
                ],
                providerSessions: [
                  {
                    id: "provider-session:router-hold",
                    capabilities: { turns: { supportsActiveSteering: true } },
                  },
                ],
              }) as unknown as OrchestrationV2ThreadProjection,
          ),
        dispatch: (command) =>
          Effect.sync(() => {
            dispatched.push(command);
            return { sequence: 1, storedEvents: [] } as never;
          }),
      }),
    ),
    Layer.provide(ServerSettings.layerTest()),
    Layer.provide(layerRuntime),
  );
  return Effect.gen(function* () {
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const result = yield* threads.sendToThread({
      projectId,
      threadId,
      commandId,
      messageId,
      text: "FYI, the review is complete.",
      attachments: [],
      mode: "auto",
      createdBy: "agent",
      creationSource: "mcp",
      ...options,
    });
    expect(dispatched).toHaveLength(1);
    expect(dispatched[0]).toMatchObject({
      type: "message.dispatch",
      dispatchMode: parks
        ? { type: "steer_active", targetRunId: runId }
        : { type: "queue_after_active" },
      ...(parks ? { deliveryIntent: "auto", nowDelivery: true, awaitToolBoundary: true } : {}),
    });
    if (!parks) {
      expect(dispatched[0]).not.toHaveProperty("deliveryIntent");
      expect(dispatched[0]).not.toHaveProperty("awaitToolBoundary");
    }
    expect(result.delivery).toBe("queued");
    expect(diagnostics).toContainEqual(
      expect.objectContaining({
        commandId,
        runId: queuedRunId,
        requestedMode: "auto",
        effectiveMode: "queued",
        atToolBoundary: false,
        interruptionReason: null,
        heldRunId: runId,
      }),
    );
    if (!parks) {
      // The task's next interval must not steer the waiting copy into the held turn either.
      const promote = threads.steerQueuedRun({ threadId, commandId, queuedRunId });
      expect(yield* promote).toBe(false);
      expect(dispatched).toHaveLength(1);
      heldTurn.hold.released = true;
      expect(
        yield* threads.steerQueuedRun({
          threadId,
          commandId,
          queuedRunId,
          requiredModel: { ...active.modelSelection, model: "different" },
        }),
      ).toBe(false);
      expect(dispatched).toHaveLength(1);
      expect(yield* promote).toBe(true);
      expect(dispatched[1]).toMatchObject({ type: "queued-message.promote-to-steer", queuedRunId });
    }
  }).pipe(
    Effect.provide(
      Layer.merge(
        layerTest,
        Logger.layer([
          Logger.make(({ fiber }) => {
            diagnostics.push(fiber.getRef(References.CurrentLogAnnotations));
          }),
        ]),
      ),
    ),
  );
});

it.effect("a scoped wait follows a queued run after another run starts ahead of it", () =>
  Effect.gen(function* () {
    const projectId = ProjectId.make("project:wait-queued-reordered");
    const threadId = ThreadId.make("thread:wait-queued-reordered");
    const runId = RunId.make("run:queued-first");
    const aheadRunId = RunId.make("run:started-first");
    const subscribed = yield* Deferred.make<void>();
    const events = yield* Queue.unbounded<OrchestrationV2StoredEvent>();
    const run = (id: RunId, ordinal: number, status: OrchestrationV2Run["status"]) =>
      ({
        id,
        ordinal,
        status,
        userMessageId: MessageId.make(`message:${id}`),
        startedAt: status === "queued" ? null : DateTime.makeUnsafe(ordinal * 1_000),
        completedAt: status === "queued" ? null : DateTime.makeUnsafe(ordinal * 2_000),
      }) as unknown as OrchestrationV2Run;
    let runs = [run(runId, 1, "queued")];
    const layerTest = Layer.fresh(ThreadManagementService.layer).pipe(
      Layer.provide(
        layerWithEvents({
          getThreadEventSequence: () => Effect.succeed(0),
          restartContinuationPending: () => Effect.succeed(false),
          streamStoredEventsFrom: (input) =>
            input?.eventType === "run.updated"
              ? Stream.fromEffect(Deferred.succeed(subscribed, undefined)).pipe(
                  Stream.drain,
                  Stream.concat(Stream.fromQueue(events)),
                )
              : Stream.never,
          getThreadRecords: (_threadId, _fields, filter) =>
            Effect.sync(
              () =>
                ({
                  thread: { id: threadId, projectId, deletedAt: null },
                  runs,
                  messages: runs
                    .filter((run) => filter?.messageRunIds?.includes(run.id))
                    .map((run) => ({
                      id: run.userMessageId,
                      runId: run.id,
                      role: "user",
                      text: "Run the suite.",
                    })),
                  subagents: [],
                  providerThreads: [],
                }) as unknown as OrchestrationV2ThreadProjection,
            ),
        }),
      ),
      Layer.provide(ServerSettings.layerTest()),
      Layer.provide(layerRuntime),
    );
    const service = yield* ThreadManagementService.ThreadManagementService.pipe(
      Effect.provide(layerTest),
    );
    const waited = yield* service
      .waitForThread({
        projectId,
        threadId,
        runId,
        timeoutMs: 1_000,
        untilDelegatedWorkSettled: true,
      })
      .pipe(Effect.forkChild);
    yield* Deferred.await(subscribed);
    // The queued run started after the other one and was assigned a new ordinal.
    const target = run(runId, 3, "completed");
    runs = [run(aheadRunId, 2, "completed"), target];
    yield* Queue.offer(events, {
      sequence: 1,
      event: { type: "run.updated", threadId, payload: target },
    } as unknown as OrchestrationV2StoredEvent);
    yield* TestClock.adjust("1 second");
    expect(yield* Fiber.join(waited)).toMatchObject({
      timedOut: false,
      resultRun: { id: runId, ordinal: 3, status: "completed" },
    });
  }),
);

it.effect("a settled wait names the last answer, not a later compaction, as the result", () =>
  Effect.gen(function* () {
    const projectId = ProjectId.make("project:thread-management:compaction-result");
    const threadId = ThreadId.make("thread:thread-management:compaction-result");
    const runIdOf = (name: string) => RunId.make(`run:thread-management:compaction-result:${name}`);
    const at = (seconds: number) => DateTime.makeUnsafe(seconds * 1_000);
    const run = (name: string, ordinal: number) =>
      ({
        id: runIdOf(name),
        ordinal,
        status: "completed",
        userMessageId: `message:${name}`,
        startedAt: at(ordinal * 2 - 1),
        completedAt: at(ordinal * 2),
      }) as unknown as OrchestrationV2Run;
    // After the turn that answered: a monitor update, then an idle compaction.
    const runs = [run("answer", 1), run("monitor", 2), run("compact", 3)];
    const message = (name: string, text: string, notification?: object) => ({
      id: `message:${name}`,
      runId: runIdOf(name),
      role: "user",
      text,
      createdBy: "agent",
      ...(notification === undefined ? {} : { notification }),
    });
    const messages = [
      message("answer", "Do it"),
      message("monitor", "Monitor update", { source: { kind: "monitor" }, outcome: "updated" }),
      message("compact", "/compact"),
    ];
    const layerTest = Layer.fresh(ThreadManagementService.layer).pipe(
      Layer.provide(
        layerWithEvents({
          getThreadEventSequence: () => Effect.succeed(0),
          restartContinuationPending: () => Effect.succeed(false),
          readDelegatedTaskResult: () =>
            Effect.succeed({
              pending: false,
              messages: messages as unknown as OrchestrationV2ThreadProjection["messages"],
            }),
          streamStoredEventsFrom: () => Stream.never,
          getThreadRecords: (_threadId, _fields, filter) =>
            Effect.sync(
              () =>
                ({
                  thread: { id: threadId, projectId, deletedAt: null },
                  runs,
                  messages: filter?.monitorNotificationsOnly
                    ? messages.filter((entry) => entry.notification !== undefined)
                    : [],
                  subagents: [],
                  providerThreads: [],
                }) as unknown as OrchestrationV2ThreadProjection,
            ),
        }),
      ),
      Layer.provide(ServerSettings.layerTest()),
      Layer.provide(layerRuntime),
    );
    const service = yield* ThreadManagementService.ThreadManagementService.pipe(
      Effect.provide(layerTest),
    );
    const wait = {
      projectId,
      threadId,
      timeoutMs: 60 * 60 * 1_000,
      untilDelegatedWorkSettled: true,
    };
    expect(yield* service.waitForThread(wait)).toMatchObject({
      timedOut: false,
      run: { id: runIdOf("compact") },
      resultRun: { id: runIdOf("answer") },
    });
    expect(yield* service.waitForThread({ ...wait, runId: runIdOf("compact") })).toMatchObject({
      timedOut: false,
      resultRun: { id: runIdOf("compact") },
    });
  }),
);

// A remote parent follows its task there with this settled wait. An unread FYI queued
// behind the child's answer kept the wait open, so the parent here never got the result.
it.effect("a settled wait does not wait on an unread FYI", () =>
  Effect.gen(function* () {
    const projectId = ProjectId.make("project:thread-management:unread-fyi");
    const threadId = ThreadId.make("thread:thread-management:unread-fyi");
    const answer = {
      id: RunId.make("run:thread-management:unread-fyi:answer"),
      ordinal: 1,
      status: "completed",
      userMessageId: "message:answer",
      startedAt: DateTime.makeUnsafe(1_000),
      completedAt: DateTime.makeUnsafe(2_000),
    } as unknown as OrchestrationV2Run;
    const fyi = (overrides: Partial<OrchestrationV2Run> = {}) =>
      ({
        id: RunId.make("run:thread-management:unread-fyi:fyi"),
        ordinal: 2,
        status: "queued",
        userMessageId: "message:fyi",
        startedAt: null,
        completedAt: null,
        inboxOnly: true,
        ...overrides,
      }) as unknown as OrchestrationV2Run;
    const waitWith = (runs: ReadonlyArray<OrchestrationV2Run>) =>
      Effect.gen(function* () {
        const service = yield* ThreadManagementService.ThreadManagementService.pipe(
          Effect.provide(
            Layer.fresh(ThreadManagementService.layer).pipe(
              Layer.provide(
                layerWithEvents({
                  getThreadEventSequence: () => Effect.succeed(0),
                  restartContinuationPending: () => Effect.succeed(false),
                  readDelegatedTaskResult: () => Effect.succeed({ pending: false, messages: [] }),
                  streamStoredEventsFrom: () => Stream.never,
                  getThreadRecords: () =>
                    Effect.succeed({
                      thread: { id: threadId, projectId, deletedAt: null },
                      runs,
                      messages: [],
                      subagents: [],
                      providerThreads: [],
                    } as unknown as OrchestrationV2ThreadProjection),
                }),
              ),
              Layer.provide(ServerSettings.layerTest()),
              Layer.provide(layerRuntime),
            ),
          ),
        );
        const waited = yield* service
          .waitForThread({ projectId, threadId, timeoutMs: 1_000, untilDelegatedWorkSettled: true })
          .pipe(Effect.forkChild);
        yield* TestClock.adjust("1 second");
        return yield* Fiber.join(waited);
      });
    for (const unread of [fyi(), fyi({ inboxFlushAt: DateTime.makeUnsafe(3_600_000) })]) {
      expect(yield* waitWith([answer, unread])).toMatchObject({
        timedOut: false,
        resultRun: { id: answer.id },
      });
    }
    // A delivery that may already have reached the provider is still work to wait on.
    expect(yield* waitWith([answer, fyi({ deliveryUncertain: true })])).toMatchObject({
      timedOut: true,
    });
  }),
);

// Moved from ThreadManagementService.test.ts once upstream retired the mock harness these cases use.
const layerReceiptsTest = CommandReceiptStore.layer.pipe(
  Layer.provide(SqlitePersistence.layerMemory),
);

it.effect.each(["requeued", "retired", "reassigned during lookup"] as const)(
  "waitForThread follows a promoted message when its steer is %s",
  (outcome) =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("project:wait-requeued-steer");
      const threadId = ThreadId.make("thread:wait-requeued-steer");
      const original = RunId.make("run:original");
      const receiving = RunId.make("run:receiving");
      const fallback = RunId.make("run:fallback");
      const messageId = MessageId.make("message:promoted");
      const subscribed = yield* Deferred.make<void>();
      const terminalPendingRead = yield* Deferred.make<void>();
      const events = yield* Queue.unbounded<OrchestrationV2StoredEvent>();
      const deliveries = yield* Queue.unbounded<OrchestrationV2StoredEvent>();
      const originalRun = {
        id: original,
        status: "cancelled" as const,
        startedAt: null,
        ordinal: 2,
        userMessageId: messageId,
      };
      const receivingRun = {
        id: receiving,
        startedAt: DateTime.makeUnsafe(0),
        ordinal: 1,
        userMessageId: MessageId.make("message:earlier"),
      };
      const fallbackRun = { id: fallback, ordinal: 3, userMessageId: messageId };
      let runs: ReadonlyArray<object> = [originalRun, { ...receivingRun, status: "running" }];
      let destination = receiving;
      let receivingEnded = false;
      let pending = true;
      const steerItem = {
        type: "user_message",
        runId: receiving,
        messageId,
        status: "pending",
        inputIntent: "promoted_queued_to_steer",
      };
      const layerTest = ThreadManagementService.layer.pipe(
        Layer.provide(Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({})),
        Layer.provide(
          Layer.mock(Orchestrator.OrchestratorV2)({
            getThreadEventSequence: () => Effect.succeed(0),
            restartContinuationPending: () => Effect.succeed(false),
            hasUnreadSteer: () =>
              Effect.sync(() => pending).pipe(
                Effect.tap(() =>
                  receivingEnded ? Deferred.succeed(terminalPendingRead, undefined) : Effect.void,
                ),
              ),
            awaitActiveSteerDelivery: () => Effect.never,
            streamStoredEventsFrom: (input) =>
              input?.eventType === "run.updated"
                ? Stream.fromEffect(Deferred.succeed(subscribed, undefined)).pipe(
                    Stream.drain,
                    Stream.concat(Stream.fromQueue(events)),
                  )
                : input?.eventType === "turn-item.updated"
                  ? Stream.fromQueue(deliveries)
                  : Stream.never,
            getThreadRecords: (_id, fields) =>
              Effect.gen(function* () {
                const projection = {
                  thread: { id: threadId, projectId, deletedAt: null },
                  runs,
                  messages: [{ id: messageId, runId: destination }],
                  turnItems: pending ? [steerItem] : [],
                } as unknown as OrchestrationV2ThreadProjection;
                if (
                  outcome === "reassigned during lookup" &&
                  receivingEnded &&
                  pending &&
                  fields.some((field) => field === "runs")
                ) {
                  pending = false;
                  destination = fallback;
                  runs = [...runs, { ...fallbackRun, status: "queued" }];
                }
                if (
                  receivingEnded &&
                  (pending
                    ? fields.some((field) => field === "turnItems")
                    : outcome === "reassigned during lookup" &&
                      fields.some((field) => field === "messages"))
                ) {
                  yield* Deferred.succeed(terminalPendingRead, undefined);
                }
                return projection;
              }),
          }),
        ),
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(layerReceiptsTest),
      );
      const service = yield* ThreadManagementService.ThreadManagementService.pipe(
        Effect.provide(layerTest),
      );
      const waited = yield* service
        .waitForThread({ projectId, threadId, runId: original, timeoutMs: 60_000 })
        .pipe(Effect.forkChild);
      yield* Deferred.await(subscribed);

      const completed = { ...receivingRun, status: "completed" };
      receivingEnded = true;
      runs = [originalRun, completed];
      yield* Queue.offer(events, {
        sequence: 1,
        event: { type: "run.updated", threadId, payload: completed },
      } as unknown as OrchestrationV2StoredEvent);
      yield* Effect.race(Deferred.await(terminalPendingRead), Fiber.await(waited));
      expect(yield* Deferred.isDone(terminalPendingRead)).toBe(true);

      pending = false;
      if (outcome !== "retired") {
        destination = fallback;
        const resolved = { ...fallbackRun, status: "completed" };
        runs = [originalRun, completed, resolved];
        yield* Queue.offer(events, {
          sequence: 2,
          event: { type: "run.updated", threadId, payload: resolved },
        } as unknown as OrchestrationV2StoredEvent);
      } else {
        yield* Queue.offer(deliveries, {
          sequence: 2,
          event: {
            type: "turn-item.updated",
            threadId,
            payload: { ...steerItem, status: "cancelled" },
          },
        } as unknown as OrchestrationV2StoredEvent);
      }

      expect(yield* Fiber.join(waited)).toMatchObject({
        timedOut: false,
        run: { id: outcome === "retired" ? receiving : fallback, status: "completed" },
      });
    }),
);

it.effect(
  "waitForThread without runId skips a queued run cancelled while an earlier run is active",
  () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("project:thread-management:wait-cancelled-queued");
      const threadId = ThreadId.make("thread:thread-management:wait-cancelled-queued");
      const activeRunId = RunId.make("run:thread-management:wait-cancelled-queued:1");
      const cancelledRunId = RunId.make("run:thread-management:wait-cancelled-queued:2");
      let subscribed = yield* Deferred.make<void>();
      const cancellationRead = yield* Deferred.make<void>();
      const events = yield* Queue.unbounded<OrchestrationV2StoredEvent>();
      const at = (seconds: number) => DateTime.makeUnsafe(seconds * 1_000);
      let runs = [
        {
          id: activeRunId,
          ordinal: 1,
          status: "running" as OrchestrationV2Run["status"],
          startedAt: at(0),
          completedAt: null as DateTime.Utc | null,
        },
        {
          id: cancelledRunId,
          ordinal: 2,
          status: "queued" as OrchestrationV2Run["status"],
          startedAt: null,
          completedAt: null as DateTime.Utc | null,
        },
      ];
      const layerTest = ThreadManagementService.layer.pipe(
        Layer.provide(Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({})),
        Layer.provide(
          Layer.mock(Orchestrator.OrchestratorV2)({
            getThreadEventSequence: () => Effect.succeed(0),
            restartContinuationPending: () => Effect.succeed(false),
            awaitRestartContinuation: () => Effect.never,
            streamStoredEventsFrom: (input) =>
              input?.eventType === "run.updated"
                ? Stream.fromEffect(Deferred.succeed(subscribed, undefined)).pipe(
                    Stream.drain,
                    Stream.concat(Stream.fromQueue(events)),
                  )
                : Stream.never,
            getThreadRecords: () =>
              Effect.gen(function* () {
                const snapshot = runs;
                if (snapshot[1]?.status === "cancelled" && snapshot[0]?.status === "running") {
                  yield* Deferred.succeed(cancellationRead, undefined);
                }
                return {
                  thread: { id: threadId, projectId, deletedAt: null },
                  runs: snapshot,
                  messages: [],
                } as unknown as OrchestrationV2ThreadProjection;
              }),
          }),
        ),
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(layerReceiptsTest),
      );
      const service = yield* ThreadManagementService.ThreadManagementService.pipe(
        Effect.provide(layerTest),
      );

      const whileQueued = yield* service
        .waitForThread({ projectId, threadId, timeoutMs: 60 * 60 * 1_000 })
        .pipe(Effect.forkChild);
      yield* Deferred.await(subscribed);
      runs = [runs[0]!, { ...runs[1]!, status: "cancelled", completedAt: at(1) }];
      yield* Queue.offer(events, {
        sequence: 1,
        event: { type: "run.updated", threadId, payload: runs[1] },
      } as unknown as OrchestrationV2StoredEvent);
      yield* Deferred.await(cancellationRead);
      runs = [{ ...runs[0]!, status: "completed", completedAt: at(2) }, runs[1]!];
      yield* Queue.offer(events, {
        sequence: 2,
        event: { type: "run.updated", threadId, payload: runs[0] },
      } as unknown as OrchestrationV2StoredEvent);
      expect(yield* Fiber.join(whileQueued)).toMatchObject({
        timedOut: false,
        run: { id: activeRunId, status: "completed" },
      });

      subscribed = yield* Deferred.make<void>();
      runs = [{ ...runs[0]!, status: "running", completedAt: null }, runs[1]!];
      const afterCancel = yield* service
        .waitForThread({ projectId, threadId, timeoutMs: 60 * 60 * 1_000 })
        .pipe(Effect.forkChild);
      yield* Effect.race(Deferred.await(subscribed), Fiber.await(afterCancel));
      expect(yield* Deferred.isDone(subscribed)).toBe(true);
      runs = [{ ...runs[0]!, status: "completed", completedAt: at(2) }, runs[1]!];
      yield* Queue.offer(events, {
        sequence: 3,
        event: { type: "run.updated", threadId, payload: runs[0] },
      } as unknown as OrchestrationV2StoredEvent);
      expect(yield* Fiber.join(afterCancel)).toMatchObject({
        timedOut: false,
        run: { id: activeRunId, status: "completed" },
      });

      const afterCompleted = yield* service.waitForThread({
        projectId,
        threadId,
        timeoutMs: 60 * 60 * 1_000,
      });
      expect(afterCompleted).toMatchObject({
        timedOut: false,
        run: { id: activeRunId, status: "completed" },
      });
    }),
);

it.effect("a run's delegated work excludes an earlier run's tasks, not a later run's restart", () =>
  Effect.gen(function* () {
    const projectId = ProjectId.make("project:thread-management:wait-earlier");
    const threadId = ThreadId.make("thread:thread-management:wait-earlier");
    const earlierRunId = RunId.make("run:thread-management:wait-earlier:earlier");
    const runId = RunId.make("run:thread-management:wait-earlier");
    const monitorRunId = RunId.make("run:thread-management:wait-earlier:monitor");
    const at = (seconds: number) => DateTime.makeUnsafe(seconds * 1_000);
    const rootNodeId = NodeId.make("node:wait-earlier:root");
    const run = (id: RunId, ordinal: number) =>
      ({
        id,
        ordinal,
        status: "completed",
        rootNodeId,
        userMessageId: MessageId.make(`message:${id}`),
        startedAt: at(ordinal - 1),
        completedAt: at(ordinal),
      }) as unknown as OrchestrationV2Run;
    const monitorNotice = {
      id: MessageId.make(`message:${monitorRunId}`),
      runId: monitorRunId,
      role: "user",
      text: "Monitor update.",
      notification: { source: { kind: "monitor" }, outcome: "updated" },
    };
    // The earlier run's task is still running; a monitor update after the run lost its process.
    let monitorContinuationPending = true;
    let scopedRun = run(runId, 2);
    let settledOverride: "settled" | null = null;
    const layerTest = ThreadManagementService.layer.pipe(
      Layer.provide(Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({})),
      Layer.provide(
        Layer.mock(Orchestrator.OrchestratorV2)({
          getThreadEventSequence: () => Effect.succeed(0),
          recoveredQuestionPending: () => Effect.succeed(false),
          restartContinuationPending: (pendingRun) =>
            Effect.sync(() => pendingRun.id === monitorRunId && monitorContinuationPending),
          streamStoredEventsFrom: () => Stream.never,
          getThreadRecords: (_threadId, fields) =>
            Effect.sync(
              () =>
                ({
                  thread: {
                    id: threadId,
                    projectId,
                    deletedAt: null,
                    archivedAt: null,
                    settledOverride,
                  },
                  runs: [run(earlierRunId, 1), scopedRun, run(monitorRunId, 3)],
                  messages: [monitorNotice],
                  subagents: [{ runId: earlierRunId, status: "running" }],
                  providerThreads: [],
                  turnItems: fields.some((field) => field === "turnItems")
                    ? [
                        {
                          id: TurnItemId.make("item:quota-pause"),
                          type: "error",
                          status: "failed",
                          runId,
                          nodeId: rootNodeId,
                          ordinal: 1,
                          updatedAt: at(2),
                          failure: {
                            class: "usage_limit",
                            code: ROUTER_WORK_QUOTA_PAUSE,
                            resetAt: DateTime.formatIso(at(60)),
                          },
                        },
                      ]
                    : [],
                }) as unknown as OrchestrationV2ThreadProjection,
            ),
        }),
      ),
      Layer.provide(ServerSettings.layerTest()),
      Layer.provide(layerReceiptsTest),
    );
    const service = yield* ThreadManagementService.ThreadManagementService.pipe(
      Effect.provide(layerTest),
    );
    const wait = {
      projectId,
      threadId,
      runId,
      timeoutMs: 1_000,
      untilDelegatedWorkSettled: true,
    };

    const held = yield* service.waitForThread(wait).pipe(Effect.forkChild);
    yield* TestClock.adjust("1 second");
    expect((yield* Fiber.join(held)).timedOut).toBe(true);

    monitorContinuationPending = false;
    const settled = yield* service.waitForThread(wait).pipe(Effect.forkChild);
    yield* TestClock.adjust("1 second");
    expect(yield* Fiber.join(settled)).toMatchObject({
      timedOut: false,
      resultRun: { id: runId },
    });

    // The same scoped wait must also wait for the fork's automatic quota recovery.
    scopedRun = { ...scopedRun, status: "failed" };
    const quotaPaused = yield* service.waitForThread(wait).pipe(Effect.forkChild);
    yield* TestClock.adjust("1 second");
    expect(yield* Fiber.join(quotaPaused)).toMatchObject({ timedOut: true });
    settledOverride = "settled";
    expect(yield* service.waitForThread(wait)).toMatchObject({
      timedOut: false,
      resultRun: { id: runId, status: "failed" },
    });
  }),
);
