import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import type { CompactionLimits } from "@t3tools/contracts/compactionLimits.fork";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderTurnId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { Provider, Story, Thread } from "../../testkit/story/Story.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const adapterFor = (id: string) =>
  ({
    instanceId: ProviderInstanceId.make(id),
    driver: ProviderDriverKind.make(id),
    getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
    openSession: () => Effect.die("These tests must not open a provider process"),
  }) as ProviderAdapter.ProviderAdapter["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.merge(
  ProviderReplayHarness.layerWithRegistry(
    { name: "turn-end-compaction" },
    ProviderAdapterRegistry.layerFromAdapters([adapterFor("codex"), adapterFor("claudeAgent")]),
    { databaseLayer: layerDatabase, runEffectWorker: false },
  ),
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
);

const threadId = ThreadId.make("thread:turn-end-compaction");
const compactIdOf = (run: OrchestrationV2Run) => `idle-compact:turn-end:${run.id}`;

const makeThread = Effect.fnUntraced(function* (options: {
  readonly driver?: string;
  readonly limits?: CompactionLimits;
}) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const sink = yield* EventSink.EventSinkV2;
  const modelSelection = {
    instanceId: ProviderInstanceId.make(options.driver ?? "codex"),
    model: "test",
  };
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create"),
    projectId: ProjectId.make("project:turn-end-compaction"),
    threadId,
    title: "Turn-end compaction",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    compactionLimits: options.limits ?? { autoCompact: 300_000 },
    createdBy: "user",
    creationSource: "web",
  });
  let events = 0;
  const event = <Event extends OrchestrationV2DomainEvent>(
    run: OrchestrationV2Run,
    occurredAt: DateTime.Utc,
    fields: Pick<Event, "type" | "payload">,
  ) =>
    ({
      id: EventId.make(`event:${(events += 1)}`),
      threadId,
      runId: run.id,
      occurredAt,
      ...fields,
    }) as Event;
  const projection = orchestrator.getThreadProjection(threadId);
  const runOf = (messageId: string) =>
    projection.pipe(Effect.map(({ runs }) => runs.find((run) => run.userMessageId === messageId)!));
  return {
    orchestrator,
    sink,
    event,
    projection,
    runOf,
    send: (
      id: string,
      fields: { readonly starts?: boolean; readonly text?: string; readonly schedule?: true } = {},
    ) =>
      orchestrator
        .dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`send:${id}`),
          messageId: MessageId.make(id),
          threadId,
          text: fields.text ?? id,
          attachments: [],
          dispatchMode: { type: fields.starts ? "start_immediately" : "queue_after_active" },
          ...(fields.schedule === true
            ? { freshContext: true, scheduledTaskId: ScheduledTaskId.make("task:daily") }
            : {}),
          createdBy: "user",
          creationSource: "web",
        })
        .pipe(Effect.andThen(runOf(id))),
    /** Ends a turn that reported `usedTokens`, and waits for the run its end starts. */
    end: Effect.fnUntraced(function* (
      run: OrchestrationV2Run,
      options: {
        readonly usedTokens?: number;
        readonly status?: "completed" | "failed" | "interrupted";
        /** A compaction the provider made during the turn, before or after that report. */
        readonly compacted?: "before" | "after";
        readonly failure?: "provider_error" | "usage_limit";
        readonly nothingStarts?: true;
      },
    ) {
      const now = yield* DateTime.now;
      const reported = DateTime.add(now, { seconds: 1 });
      const stream = yield* orchestrator.domainEventsFromNow();
      const started = yield* stream.pipe(
        Stream.flatMap((next) =>
          (next.type === "run.created" || next.type === "run.updated") &&
          next.payload.status === "starting"
            ? Stream.succeed(next.payload)
            : Stream.empty,
        ),
        Stream.runHead,
        Effect.forkScoped,
      );
      const item = {
        threadId,
        runId: run.id,
        nodeId: run.rootNodeId,
        providerThreadId: run.providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        startedAt: now,
      };
      const status = options.status ?? "completed";
      yield* sink.write({
        events: [
          ...(options.usedTokens === undefined
            ? []
            : [
                event(run, now, {
                  type: "provider-turn.updated",
                  payload: {
                    id: ProviderTurnId.make(`turn:${run.id}`),
                    providerThreadId: run.providerThreadId!,
                    nodeId: run.rootNodeId!,
                    runAttemptId: run.activeAttemptId,
                    nativeTurnRef: null,
                    ordinal: run.ordinal,
                    status: "completed",
                    startedAt: now,
                    completedAt: now,
                    tokenUsage: {
                      usedTokens: options.usedTokens,
                      updatedAt: DateTime.formatIso(reported),
                    },
                  },
                }),
              ]),
          ...(options.compacted === undefined
            ? []
            : [
                event(run, now, {
                  type: "turn-item.updated",
                  payload: {
                    ...item,
                    id: TurnItemId.make(`compaction:${run.id}`),
                    type: "compaction",
                    ordinal: 1_000,
                    driver: ProviderDriverKind.make("codex"),
                    status: "completed",
                    title: "Context compacted",
                    completedAt: DateTime.add(reported, {
                      seconds: options.compacted === "before" ? -1 : 1,
                    }),
                    updatedAt: now,
                  },
                }),
              ]),
          ...(options.failure === undefined
            ? []
            : [
                event(run, now, {
                  type: "turn-item.updated",
                  payload: {
                    ...item,
                    id: TurnItemId.make(`error:${run.id}`),
                    type: "error",
                    ordinal: 1_001,
                    status: "failed",
                    title: "Turn failed",
                    failure: {
                      class: options.failure,
                      message: "The turn failed.",
                      code: null,
                      retryable: null,
                      ...(options.failure === "usage_limit"
                        ? { resetAt: DateTime.formatIso(DateTime.add(now, { hours: 3 })) }
                        : {}),
                    },
                    completedAt: now,
                    updatedAt: now,
                  },
                }),
              ]),
          event(run, now, {
            type: "run.updated",
            payload: { ...run, status, startedAt: run.startedAt ?? now, completedAt: now },
          }),
        ] as ReadonlyArray<OrchestrationV2DomainEvent>,
      });
      if (options.nothingStarts) return undefined;
      return Option.getOrUndefined(yield* Fiber.join(started));
    }),
  };
});

it.effect.each(["codex", "claudeAgent"])(
  "compacts a %s thread once its turn has ended past the limit, then starts what was queued",
  (driver) =>
    Effect.gen(function* () {
      const thread = yield* makeThread({
        driver,
        limits: { reminder: 200_000, autoCompact: 300_000, provider: 400_000 },
      });
      const first = yield* thread.send("first", { starts: true });
      yield* thread.send("second");
      yield* thread.send("third");

      const compaction = yield* thread.end(first, { usedTokens: 300_000 });
      expect(compaction?.userMessageId).toBe(compactIdOf(first));
      const during = yield* thread.projection;
      expect(during.messages.find((message) => message.runId === compaction?.id)).toMatchObject({
        text: "/compact",
        idleCompaction: "onReturn",
        createdBy: "agent",
        creationSource: "server",
      });
      expect(during.runs.filter((run) => run.status === "queued")).toHaveLength(2);

      const second = yield* thread.end(compaction!, { usedTokens: 60_000 });
      expect(second?.userMessageId).toBe("second");
      // Under the limit the next turn starts at once; over it again, the thread compacts again.
      const third = yield* thread.end(second!, { usedTokens: 299_999 });
      expect(third?.userMessageId).toBe("third");
      const again = yield* thread.end(third!, { usedTokens: 350_000 });
      expect(again?.userMessageId).toBe(compactIdOf(third!));
      const { messages } = yield* thread.projection;
      expect(messages.filter((message) => message.role === "user").map(({ text }) => text)).toEqual(
        ["first", "/compact", "second", "third", "/compact"],
      );
    }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("compacts with nothing queued, and never compacts a compaction", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    const compaction = yield* thread.end(first, { usedTokens: 310_000 });
    expect(compaction?.userMessageId).toBe(compactIdOf(first));
    // Still over the limit: what was queued meanwhile starts, not another compaction.
    yield* thread.send("second");
    const second = yield* thread.end(compaction!, { usedTokens: 310_000 });
    expect(second?.userMessageId).toBe("second");
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("compacts beside messages that stay held or wait in the inbox", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    const held = yield* thread.send("held");
    const now = yield* DateTime.now;
    yield* thread.sink.write({
      events: [
        thread.event(held, now, {
          type: "run.updated",
          payload: { ...held, queueHeld: true },
        }) as OrchestrationV2DomainEvent,
      ],
    });
    yield* thread.orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:fyi"),
      messageId: MessageId.make("fyi"),
      threadId,
      text: "Build log saved.",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "mcp",
      inboxOnly: true,
    });
    const compaction = yield* thread.end(first, { usedTokens: 310_000 });
    expect(compaction?.userMessageId).toBe(compactIdOf(first));
    expect(yield* thread.runOf("held")).toMatchObject({ status: "queued", queueHeld: true });
    expect(yield* thread.runOf("fyi")).toMatchObject({ status: "queued", inboxOnly: true });
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("starts the queue after a compaction that failed, without repeating anything", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    yield* thread.send("second");
    const compaction = yield* thread.end(first, { usedTokens: 310_000 });
    const second = yield* thread.end(compaction!, { status: "failed", failure: "provider_error" });
    expect(second?.userMessageId).toBe("second");
    const { runs } = yield* thread.projection;
    expect(runs.map((run) => [run.userMessageId, run.status])).toEqual([
      ["first", "completed"],
      [compactIdOf(first), "failed"],
      ["second", "starting"],
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("starts the queue after a compaction that hit a usage limit", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const limited = { status: "failed", failure: "usage_limit" } as const;
    const first = yield* thread.send("first", { starts: true });
    yield* thread.send("second");
    const compaction = yield* thread.end(first, { usedTokens: 310_000 });
    // The next message meets the limit itself, so what resumes later is that message.
    const second = yield* thread.end(compaction!, limited);
    expect(second?.userMessageId).toBe("second");
    // The same holds for the compaction T3 sends before the prompt cache expires.
    yield* thread.end(second!, { usedTokens: 60_000, nothingStarts: true });
    const early = `idle-compact:${threadId}:${second!.id}`;
    yield* thread.orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`server:${early}`),
      messageId: MessageId.make(early),
      threadId,
      text: "/compact",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "server",
      idleCompaction: "onReturn",
    });
    yield* thread.send("third");
    const third = yield* thread.end(yield* thread.runOf(early), limited);
    expect(third?.userMessageId).toBe("third");
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("offers and resumes nothing at the reset of a limit that only the compaction hit", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const store = yield* ProjectionStore.ProjectionStoreV2;
    // The list entry and the open thread work it out apart from each other.
    const shownLimits = Effect.gen(function* () {
      const listed = yield* store.getThreadShell(threadId);
      const open = ProjectionStore.threadShellFromProjection(yield* thread.projection);
      return [listed, open].map((shell) => [shell?.latestRunId, shell?.lastErrorClass]);
    });
    const candidates = store.getLimitRecoveryCandidates({
      now: yield* DateTime.now,
      autoResume: true,
      snooze: false,
    });
    const limited = { status: "failed", failure: "usage_limit", nothingStarts: true } as const;
    const first = yield* thread.send("first", { starts: true });
    const compaction = yield* thread.end(first, { usedTokens: 310_000 });
    yield* thread.end(compaction!, limited);
    expect(yield* candidates).toEqual([]);
    const none = [compaction!.id, null];
    expect(yield* shownLimits).toEqual([none, none]);
    const second = yield* thread.send("second", { starts: true });
    yield* thread.end(second, limited);
    expect((yield* candidates).map(({ id }) => id)).toEqual([threadId]);
    const own = [second.id, "usage_limit"];
    expect(yield* shownLimits).toEqual([own, own]);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("queues a message that arrives in the same moment behind the compaction", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    yield* thread.send("second");
    // The send can beat the turn's own reaction, and starts the queue itself.
    yield* thread.end(first, { usedTokens: 310_000, nothingStarts: true });
    yield* thread.send("third", { starts: true });
    const { runs } = yield* thread.projection;
    expect(runs.filter((run) => run.status === "starting").map((run) => run.userMessageId)).toEqual(
      [compactIdOf(first)],
    );
    expect((yield* thread.runOf("second")).status).toBe("queued");
    expect((yield* thread.runOf("third")).status).toBe("queued");
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect.each([
  {
    name: "auto-compact is off",
    limits: { autoCompact: "off" as const },
    end: { usedTokens: 9e5 },
  },
  { name: "the turn reported no usage", end: {} },
  {
    name: "the provider compacted after the last report",
    end: { usedTokens: 310_000, compacted: "after" as const },
  },
  { name: "the turn was stopped", end: { usedTokens: 310_000, status: "interrupted" as const } },
])("starts the queue without compacting when $name", ({ limits, end }) =>
  Effect.gen(function* () {
    const thread = yield* makeThread(limits === undefined ? {} : { limits });
    const first = yield* thread.send("first", { starts: true });
    yield* thread.send("second");
    expect((yield* thread.end(first, end))?.userMessageId).toBe("second");
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

// The `/compact` would reach the main conversation, whose size the schedule's says nothing about.
it.effect("does not compact the main conversation for a schedule's own session", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    yield* thread.end(first, { usedTokens: 1_000, nothingStarts: true });
    const daily = yield* thread.send("daily", { starts: true, schedule: true });
    yield* thread.send("second");
    const second = yield* thread.end(daily, { usedTokens: 310_000 });
    expect(second?.userMessageId).toBe("second");
    expect(second?.providerThreadId).toBe(first.providerThreadId);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("compacts on a report newer than the provider's own compaction", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    const next = yield* thread.end(first, { usedTokens: 310_000, compacted: "before" });
    expect(next?.userMessageId).toBe(compactIdOf(first));
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("leaves a thread that settled itself during the turn alone", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    yield* thread.send("second");
    const { thread: current } = yield* thread.projection;
    const now = yield* DateTime.now;
    yield* thread.sink.write({
      events: [
        thread.event(first, now, {
          type: "thread.settled",
          payload: { ...current, settledOverride: "settled", settledAt: now },
        }) as OrchestrationV2DomainEvent,
      ],
    });
    expect((yield* thread.end(first, { usedTokens: 310_000 }))?.userMessageId).toBe("second");
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("does not add a compaction in front of a queued one", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    yield* thread.send("mine", { text: "/compact" });
    expect((yield* thread.end(first, { usedTokens: 310_000 }))?.userMessageId).toBe("mine");
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("keeps a delegated task with the compaction of its child", () =>
  Effect.gen(function* () {
    const thread = yield* makeThread({});
    const first = yield* thread.send("first", { starts: true });
    const delegatedTaskId = NodeId.make("node:task");
    const compaction = yield* thread.end({ ...first, delegatedTaskId }, { usedTokens: 310_000 });
    expect(compaction?.delegatedTaskId).toBe(delegatedTaskId);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

describe("across a whole turn", () => {
  const story = Story.make({
    name: "turn-end-compaction",
    providers: { codex: {} },
    settings: {
      compactionRules: [{ match: { threadType: "regular" }, limits: { autoCompact: 300_000 } }],
    },
  });
  const compactionStarts = (threadId: ThreadId) => [
    Story.call(Provider.compactThread, { threadId, text: "/compact" }),
    Story.succeed(Provider.compactThread),
    Story.emit(Provider.turnRunning(threadId)),
  ];
  const sent = (texts: ReadonlyArray<string>) => (p: OrchestrationV2ThreadProjection) =>
    expect(
      p.runs.map((run) => p.messages.find((message) => message.id === run.userMessageId)?.text),
    ).toEqual(texts);

  it.effect("delivers a steer the ended turn never read once, after the compaction", () => {
    const t1 = Thread.ref("turn-end-late-steer");
    return story(
      Story.runningTurn(t1, "first"),
      Story.emit(Provider.turnRunning(t1, 310_000)),
      Story.when(Thread.steer(t1, "redirect")),
      Story.call(Provider.steerTurn, { threadId: t1 }),
      Story.emit(Provider.turnCompleted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerError("turn already completed")),
      compactionStarts(t1),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "redirect"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["completed", "completed", "completed"]),
      Story.projection(t1, sent(["first", "/compact", "redirect"])),
    );
  });

  it.effect("starts the queue once when the server restarts during the compaction", () => {
    const t1 = Thread.ref("turn-end-restart");
    return story(
      Story.runningTurn(t1, "first"),
      Story.emit(Provider.turnRunning(t1, 310_000)),
      Story.when(Thread.queue(t1, "later")),
      Story.emit(Provider.turnCompleted(t1)),
      compactionStarts(t1),
      Story.reconcile("startup"),
      Story.resumeQueuedRuns(),
      Story.turnStarts(t1, "later"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.projection(t1, sent(["first", "/compact", "later"])),
    );
  });

  it.effect("holds the queue when a person stops the compaction", () => {
    const t1 = Thread.ref("turn-end-stop");
    return story(
      Story.runningTurn(t1, "first"),
      Story.emit(Provider.turnRunning(t1, 310_000)),
      Story.when(Thread.queue(t1, "later")),
      Story.emit(Provider.turnCompleted(t1)),
      compactionStarts(t1),
      Story.when(Thread.stop(t1)),
      Story.call(Provider.interruptTurn, { threadId: t1 }),
      Story.succeed(Provider.interruptTurn),
      Story.emit(Provider.turnInterrupted(t1)),
      Story.runs(t1, ["completed", "queued:held", "interrupted"]),
    );
  });
});
