import { expect, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  type OrchestrationV2Run,
  type OrchestrationV2ServerCommand,
  ProviderTurnId,
  type OrchestrationV2StoredEvent,
  type OrchestrationV2ThreadProjection,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Queue from "effect/Queue";
import * as References from "effect/References";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { ClaudeKeepWarm } from "../provider/ClaudeKeepWarm.fork.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";

import { layerTest as layerRuntime } from "./ThreadStop.fork.testkit.ts";

function layerWithEvents(input: Partial<Orchestrator.OrchestratorV2["Service"]>) {
  return Layer.effect(
    Orchestrator.OrchestratorV2,
    Effect.map(Orchestrator.OrchestratorV2, (original) => ({ ...original, ...input })),
  );
}

it.effect("queues an automatic send behind a router-held Claude turn", () => {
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
    ordinal: 1,
    status: "running",
    activeAttemptId,
  };
  const heldTurn = {
    threadId,
    runId,
    providerTurnId,
    session: "native-claude",
    hold: { resetAt: "2026-11-22T04:00:00Z", releaseAt: "2026-11-22T03:40:00Z" },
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
    });
    expect(dispatched).toHaveLength(1);
    expect(dispatched[0]).toMatchObject({
      type: "message.dispatch",
      dispatchMode: { type: "queue_after_active" },
    });
    expect(dispatched[0]).not.toHaveProperty("deliveryIntent");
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
