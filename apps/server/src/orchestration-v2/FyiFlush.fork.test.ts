import { expect, it } from "@effect/vitest";
import type { ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_FYI_FLUSH_DELAYS,
  FyiFlushDelays,
  resolveFyiFlushDelayMs,
} from "@t3tools/contracts/fyiFlush.fork";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";

import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as RemoteReport from "../peer/RemoteReportToDelivery.fork.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import { PeerMcpClient, PeerTransportFailure } from "../peer/PeerMcpClient.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { ServerActivation } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as FyiFlush from "./FyiFlush.fork.ts";
import { codexHoldKey } from "./CodexHoldNotice.fork.ts";
import { claudeHoldNoticeIds } from "./HoldNotice.fork.ts";
import { sentClaudeWaitNoticesQuery } from "./HoldNoticeStale.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { prepareQueuedAgentReportDelivery } from "./QueuedAgentReportDelivery.fork.ts";
import { queuedAgentReportBatch } from "./QueuedRunOrder.ts";
import {
  reportToDeliveryFailureItemId,
  reportToHoldNoticePrefix,
} from "./ReportToDeliveryFailure.fork.ts";
import * as ReportToNotices from "./ReportToNotices.fork.ts";
import { isSubscriptionNotice } from "./SubscriptionNotice.fork.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const MINUTE_MS = 60_000;
const decodeDelays = Schema.decodeUnknownSync(FyiFlushDelays);
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "test" };
const layerDatabase = SqlitePersistence.layerMemory;
const codexAdapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("FYI flush tests must not open a provider process"),
} as ProviderAdapter.ProviderAdapter["Service"];
const peerEnvironmentId = EnvironmentId.make("owner-environment");
type Peer = { online: boolean; readonly calls: Array<Record<string, unknown>> };
/** The real delivery service with a peer that records each call that reaches it. */
const layerRemoteOutbox = (peer: Peer) =>
  RemoteReport.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(PeerMcpClient, {
          call: ({ arguments: received, success }) =>
            peer.online
              ? Effect.suspend(() => {
                  peer.calls.push(received);
                  return Schema.decodeEffect(success)({}).pipe(Effect.orDie);
                })
              : Effect.fail(
                  PeerTransportFailure.from({ kind: "unreachable", label: "Peer", urls: [] }),
                ),
        }),
        Layer.mock(PeerLinks)({
          get: () =>
            Effect.succeedSome({
              environmentId: peerEnvironmentId,
              label: "Owner",
              urls: [],
              access: "full-access",
              linkedAt: DateTime.makeUnsafe(0),
              expiresAt: DateTime.makeUnsafe(24 * 60 * MINUTE_MS),
              lastReachedAt: null,
              lastError: null,
            }),
        }),
        Layer.succeed(ServerEnvironmentIdentity, {
          getEnvironmentId: Effect.succeed(EnvironmentId.make("reporter-environment")),
        }),
      ),
    ),
  );
// The first event stream fails, as a store outage would; resubscribing reads the real one.
const layerFailingFirstStream = Layer.effect(
  Orchestrator.OrchestratorV2,
  Effect.map(
    Orchestrator.OrchestratorV2,
    (orchestrator): Orchestrator.OrchestratorV2["Service"] => {
      let subscriptions = 0;
      return {
        ...orchestrator,
        domainEventsFromNow: (reactor) =>
          subscriptions++ === 0
            ? Effect.succeed(Stream.die(new Error("event stream lost")))
            : orchestrator.domainEventsFromNow(reactor),
      };
    },
  ),
);
const layerFor = (
  fyiFlushDelays?: FyiFlushDelays,
  adapter = codexAdapter,
  variant: { readonly peer?: Peer; readonly failFirstStream?: true } = {},
) =>
  Layer.mergeAll(
    ReportToNotices.layer,
    variant.failFirstStream === true
      ? FyiFlush.layer.pipe(Layer.provide(layerFailingFirstStream))
      : FyiFlush.layer,
  ).pipe(
    Layer.provide(layerDatabase),
    Layer.provide(ServerSettings.layerTest(fyiFlushDelays === undefined ? {} : { fyiFlushDelays })),
    Layer.provideMerge(
      (variant.peer !== undefined
        ? layerRemoteOutbox(variant.peer)
        : Layer.mock(RemoteReport.RemoteReportToDelivery)({ start: () => Effect.void })
      ).pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            EventStore.layerFromOrchestrationEventStore.pipe(
              Layer.provide(OrchestrationEventStore.layer),
              Layer.provide(layerDatabase),
            ),
            ProjectionStore.layer.pipe(
              Layer.provide(NodeCrypto.layerDigest),
              Layer.provide(layerDatabase),
            ),
            ProviderReplayHarness.layerWithRegistry(
              { name: "fyi-flush" },
              ProviderAdapterRegistry.layerFromAdapters([adapter]),
              { databaseLayer: layerDatabase, runEffectWorker: false },
            ),
          ),
        ),
      ),
    ),
  );

const ownerId = ThreadId.make("thread:owner");
const childId = ThreadId.make("thread:child");

const setup = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  for (const [threadId, title, extra] of [
    [ownerId, "Coordinator", {}],
    [childId, "Worker", { reportTo: { threadId: ownerId } }],
  ] as const) {
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${threadId}`),
      projectId: ProjectId.make("project:fyi"),
      threadId,
      title,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      ...extra,
    });
  }
});

const sendTo = (
  threadId: ThreadId,
  id: string,
  options: {
    readonly inbox?: boolean;
    readonly flushInMs?: number;
    readonly notice?: boolean;
  } = {},
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const now = yield* DateTime.now;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`dispatch:${id}`),
      messageId: MessageId.make(id),
      threadId,
      text: `Update ${id}`,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: options.inbox === true ? "agent" : "user",
      creationSource: options.notice === true ? "server" : options.inbox === true ? "mcp" : "web",
      ...(options.inbox === true ? { inboxOnly: true as const } : {}),
      ...(options.flushInMs === undefined
        ? {}
        : { inboxFlushAt: DateTime.add(now, { milliseconds: options.flushInMs }) }),
      ...(options.notice === true
        ? {
            notification: {
              source: { kind: "system" as const },
              outcome: "failed" as const,
              summary: id,
            },
          }
        : {}),
    });
  });

const runsOf = (threadId: ThreadId) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (orchestrator) =>
    orchestrator.getThreadProjection(threadId),
  );
const runFor = (runs: ReadonlyArray<OrchestrationV2Run>, id: string) =>
  runs.find((run) => run.userMessageId === MessageId.make(id));
/** The startup scan runs in the background, so a flush it finds due starts some time later. */
const turnStarted = (id: string) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (orchestrator) =>
    orchestrator.streamDomainEventsFrom(0).pipe(
      Stream.filter(
        (event) =>
          event.type === "run.updated" &&
          event.payload.userMessageId === id &&
          event.payload.status === "starting",
      ),
      Stream.take(1),
      Stream.runDrain,
    ),
  );

it.effect("starts one turn of every pending FYI at the earliest deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* (yield* FyiFlush.FyiFlush).start();
      yield* sendTo(ownerId, "plain-fyi", { inbox: true });
      yield* sendTo(ownerId, "later-fyi", { inbox: true, flushInMs: 30 * MINUTE_MS });
      yield* sendTo(ownerId, "timed-fyi", { inbox: true, flushInMs: 15 * MINUTE_MS });
      yield* TestClock.adjust(15 * MINUTE_MS - 1);
      for (const run of (yield* runsOf(ownerId)).runs)
        expect(run).toMatchObject({ status: "queued", inboxOnly: true });

      yield* TestClock.adjust(1);
      const owner = yield* runsOf(ownerId);
      const lead = runFor(owner.runs, "timed-fyi")!;
      expect(lead.status).toBe("starting");
      expect(lead.inboxOnly).toBeUndefined();
      expect(lead.inboxFlushAt).toBeUndefined();
      // The turn carries the other FYIs, timed or not.
      const message = owner.messages.find((candidate) => candidate.id === lead.userMessageId)!;
      expect(queuedAgentReportBatch(owner, lead, message).map(({ message }) => message.id)).toEqual(
        expect.arrayContaining([MessageId.make("plain-fyi"), MessageId.make("later-fyi")]),
      );
      expect(owner.runs.filter((run) => run.status === "starting")).toHaveLength(1);
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect("leaves FYIs to a turn that starts before their deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* (yield* FyiFlush.FyiFlush).start();
      yield* sendTo(ownerId, "timed-fyi", { inbox: true, flushInMs: 15 * MINUTE_MS });
      yield* TestClock.adjust(5 * MINUTE_MS);
      yield* sendTo(ownerId, "user-turn");
      const started = yield* runsOf(ownerId);
      const turn = runFor(started.runs, "user-turn")!;
      expect(turn.status).toBe("starting");
      // That turn's prompt takes the inbox as it does today.
      // The deadline passes during that turn; no second turn starts.
      yield* TestClock.adjust(20 * MINUTE_MS);
      const after = yield* runsOf(ownerId);
      expect(runFor(after.runs, "timed-fyi")).toMatchObject({ status: "queued", inboxOnly: true });
      expect(after.runs.filter((run) => run.status === "starting")).toHaveLength(1);
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect("rearms after a restart from the stored deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* sendTo(ownerId, "timed-fyi", { inbox: true, flushInMs: 15 * MINUTE_MS });
      // Started after the FYI was stored, as after a server restart.
      yield* (yield* FyiFlush.FyiFlush).start();
      yield* TestClock.adjust(15 * MINUTE_MS);
      yield* turnStarted("timed-fyi");
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect("waits for the end of startup and then sees FYIs stored meanwhile", () => {
  const activated = Deferred.makeUnsafe<void>();
  return Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* sendTo(ownerId, "overdue-fyi", { inbox: true, flushInMs: MINUTE_MS });
      yield* TestClock.adjust(2 * MINUTE_MS);
      yield* (yield* FyiFlush.FyiFlush).start();
      // Recovery ends the starts it finds, so a turn started now could stay on "Starting".
      yield* TestClock.adjust(1);
      expect(runFor((yield* runsOf(ownerId)).runs, "overdue-fyi")?.status).toBe("queued");
      yield* sendTo(childId, "startup-fyi", { inbox: true, flushInMs: MINUTE_MS });
      yield* Deferred.succeed(activated, undefined);
      yield* turnStarted("overdue-fyi");
      yield* TestClock.adjust(MINUTE_MS);
      yield* turnStarted("startup-fyi");
    }),
  ).pipe(
    Effect.provideService(ServerActivation, Deferred.await(activated)),
    Effect.provide(layerFor()),
  );
});

const childRun = (id: string) =>
  Effect.gen(function* () {
    yield* sendTo(childId, id);
    return runFor((yield* runsOf(childId)).runs, id)!;
  });

const waitItem = (
  run: OrchestrationV2Run,
  id: string,
  keepWarm: ClaudeKeepWarmHold,
  status: "running" | "completed" = "running",
) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    return {
      type: "turn-item.updated",
      id: EventId.make(`event:${id}:${status}:${DateTime.toEpochMillis(now)}`),
      threadId: childId,
      occurredAt: now,
      payload: {
        type: "system_notice",
        id: TurnItemId.make(id),
        threadId: childId,
        runId: run.id,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 0,
        status,
        title: "Usage hold",
        message: "Waiting on the usage router.",
        startedAt: now,
        completedAt: status === "running" ? null : now,
        updatedAt: now,
        keepWarm,
      },
    } satisfies OrchestrationV2DomainEvent;
  });

const record = (event: OrchestrationV2DomainEvent) =>
  Effect.flatMap(EventSink.EventSinkV2, (sink) => sink.write({ events: [event] }));
const observe = (event: OrchestrationV2DomainEvent) =>
  Effect.gen(function* () {
    yield* record(event);
    yield* (yield* ReportToNotices.ReportToNotices).handle(event);
  });

const ownerNotices = Effect.map(runsOf(ownerId), ({ messages, runs }) =>
  messages
    .filter((message) => message.notification?.source.kind === "reporting_thread")
    .map((message) => ({ message, run: runs.find((run) => run.userMessageId === message.id)! })),
);

const stall = (resetAt: string): ClaudeKeepWarmHold => ({
  protectedReserve: true,
  account: "claude3",
  resetAt,
  releaseAt: resetAt,
});

// Main's Dec 9 report: three children, each paused and then stalled on claude3's reserve, sent
// seven notices where two each were due. Keyed by item, a stall the router listing dropped for
// one poll came back as a new item and a new notice for the same wait.
it.effect("sends one notice per wait across re-checks and delivers it at its deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* (yield* FyiFlush.FyiFlush).start();
      const run = yield* childRun("held-work");
      const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 5 }));
      yield* observe(yield* waitItem(run, "item:stall-1", stall(resetAt)));
      yield* TestClock.adjust(30_000);
      expect(yield* (yield* FyiFlush.FyiFlush).flush(ownerId)).toBe(false);
      yield* observe(yield* waitItem(run, "item:stall-1", stall(resetAt), "completed"));
      yield* TestClock.adjust(10_000);
      yield* observe(yield* waitItem(run, "item:stall-2", stall(resetAt)));
      yield* TestClock.adjust(60_000);
      const notices = yield* ownerNotices;
      expect(notices).toHaveLength(1);
      expect(notices[0]!.message.text).toContain("is stalled");
      expect(notices[0]!.run).toMatchObject({ status: "queued", inboxOnly: true });
      expect(DateTime.formatIso(notices[0]!.run.inboxFlushAt!)).toBe(
        DateTime.formatIso(DateTime.makeUnsafe(DEFAULT_FYI_FLUSH_DELAYS.holdMinutes * MINUTE_MS)),
      );
      // A kind change is a new wait, and the owner hears about it.
      yield* observe(yield* waitItem(run, "item:stall-2", stall(resetAt), "completed"));
      yield* observe(yield* waitItem(run, "item:held", { ...stall(resetAt), kind: "pin" }));
      expect(yield* ownerNotices).toHaveLength(2);

      yield* TestClock.adjust(15 * MINUTE_MS);
      const delivered = yield* ownerNotices;
      // The stalled notice went stale when the wait turned into a hold; the hold's notice leads.
      expect(delivered.find(({ message }) => message.text.includes("is held"))?.run.status).toBe(
        "starting",
      );
      expect(delivered.find(({ message }) => message.text.includes("is stalled"))?.run.status).toBe(
        "cancelled",
      );
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect("drops the undelivered notice of a hold that ends before its flush", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* (yield* FyiFlush.FyiFlush).start();
      const run = yield* childRun("short-hold");
      const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { minutes: 5 }));
      yield* observe(yield* waitItem(run, "item:short", stall(resetAt)));
      expect((yield* ownerNotices)[0]?.run.status).toBe("queued");
      yield* TestClock.adjust(5 * MINUTE_MS);
      yield* observe(yield* waitItem(run, "item:short", stall(resetAt), "completed"));
      yield* TestClock.adjust(46_000);
      expect((yield* ownerNotices)[0]?.run.status).toBe("cancelled");
      yield* TestClock.adjust(15 * MINUTE_MS);
      expect((yield* runsOf(ownerId)).runs.some((row) => row.status === "starting")).toBe(false);
      // The same wait comes back after its notice was dropped unread: the owner hears it again.
      yield* observe(yield* waitItem(run, "item:short-again", stall(resetAt)));
      const notices = yield* ownerNotices;
      expect(notices).toHaveLength(2);
      expect(notices.map(({ run }) => run.status).toSorted()).toEqual(["cancelled", "queued"]);
      // Still stalled 15 minutes later, so its notice wakes the owner.
      yield* TestClock.adjust(15 * MINUTE_MS);
      expect((yield* ownerNotices).map(({ run }) => run.status).toSorted()).toEqual([
        "cancelled",
        "starting",
      ]);
    }),
  ).pipe(Effect.provide(layerFor())),
);

/** A child whose owner is on another machine, with that machine's delivery worker running. */
const linkedChild = (kind: "claude" | "codex") =>
  Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    yield* engine.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${childId}`),
      projectId: ProjectId.make("project:fyi"),
      threadId: childId,
      title: "Worker",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      reportTo: { threadId: ThreadId.make("thread:peer-owner"), environmentId: peerEnvironmentId },
    });
    yield* (yield* RemoteReport.RemoteReportToDelivery).start();
    const reportTo = (yield* engine.getThreadRecords(childId, [])).thread.reportTo!;
    const run = yield* childRun("peer-hold");
    const claude = stall(DateTime.formatIso(DateTime.add(yield* DateTime.now, { minutes: 5 })));
    const codex = {
      token: EventId.make("event:codex-hold"),
      reason: "paused",
      resetAt: null,
    } as const;
    const noticeId = (generation?: number) =>
      kind === "claude"
        ? claudeHoldNoticeIds(childId, run.id, claude, generation).messageId
        : MessageId.make(reportToHoldNoticePrefix(childId) + codexHoldKey(run.id, codex));
    /** Starts or ends the wait, as the provider would report it. */
    const wait = Effect.fnUntraced(function* (
      active: boolean,
      item = "item:peer",
      report: typeof observe | typeof record = observe,
    ) {
      yield* report(
        kind === "claude"
          ? yield* waitItem(run, item, claude, active ? "running" : "completed")
          : {
              type: "run.updated",
              id: active ? codex.token : EventId.make("event:codex-released"),
              threadId: childId,
              runId: run.id,
              occurredAt: yield* DateTime.now,
              payload: active
                ? { ...run, status: "starting", codexUsageHold: codex }
                : { ...run, status: "running", codexUsageHold: null },
            },
      );
    });
    const effectId = (action: "send" | "cancel", generation?: number) =>
      EffectOutbox.peerReportEffectPrefix(reportTo, action, kind === "codex") +
      noticeId(generation);
    return {
      run,
      claude,
      messageId: noticeId(),
      noticeId,
      wait,
      effectId,
      reportTo: { ...reportTo, environmentId: peerEnvironmentId },
    };
  });

// Reported Dec 14, 2026: the owner's machine ran the delay, so a wait that ended while
// the link was down still woke the owner once the cancel had run out of retries.
it.effect.each(["claude", "codex"] as const)(
  "never sends a linked owner a %s wait that ended while the link was down",
  (kind) => {
    const peer: Peer = { online: true, calls: [] };
    return Effect.scoped(
      Effect.gen(function* () {
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const { wait, effectId, reportTo } = yield* linkedChild(kind);
        yield* wait(true);
        yield* TestClock.adjust(MINUTE_MS);
        // The thread's other reports do not wait for the notice.
        const other = MessageId.make("message:report-to:other");
        yield* (yield* RemoteReport.RemoteReportToDelivery).enqueue({ id: childId }, reportTo, {
          send: { messageId: other, text: "Done", outcome: "completed", summary: "Done" },
        });
        yield* outbox.awaitSettled(EffectOutbox.peerReportEffectPrefix(reportTo, "send") + other);
        expect(peer.calls).toMatchObject([{ notice: { messageId: other } }]);

        peer.online = false;
        yield* wait(false);
        yield* TestClock.adjust(20 * MINUTE_MS);
        peer.online = true;
        yield* TestClock.adjust(MINUTE_MS);
        yield* outbox.awaitSettled(effectId("send"));
        expect(peer.calls).toHaveLength(1);
        // Nothing went out, so nothing is cancelled and the thread shows no delivery problem.
        expect(Option.isNone(yield* outbox.get(effectId("cancel")))).toBe(true);
        const { turnItems } = yield* runsOf(childId);
        expect(turnItems.map(({ title }) => title)).not.toContain("Report delivery issue");
      }),
    ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { peer })));
  },
);

// Found in review: an ended wait's unsent notice kept its outbox id, so the same wait coming back
// was reported at the first wait's deadline, or never once that deadline had passed.
it.effect("gives a linked owner's returning wait its own full delay", () => {
  const peer: Peer = { online: true, calls: [] };
  return Effect.scoped(
    Effect.gen(function* () {
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const { messageId, wait, effectId } = yield* linkedChild("claude");
      yield* wait(true);
      yield* TestClock.adjust(2 * MINUTE_MS);
      yield* wait(false);
      yield* TestClock.adjust(8 * MINUTE_MS);
      yield* wait(true, "item:peer-again");
      yield* TestClock.adjust(14 * MINUTE_MS);
      expect(peer.calls).toEqual([]);
      yield* TestClock.adjust(MINUTE_MS);
      yield* outbox.awaitSettled(effectId("send"));
      expect(peer.calls).toMatchObject([{ notice: { messageId } }]);
    }),
  ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { peer })));
});

// Dec 22, 2026: native subagents waited at the router for hours and their parent never heard of it.
it.effect("tells a parent once about its native subagent's wait, and drops it when it ends", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* (yield* FyiFlush.FyiFlush).start();
      const parentRun = yield* childRun("starts-subagent");
      const now = yield* DateTime.now;
      const nativeId = ThreadId.make("thread:native");
      const subagentId = NodeId.make("node:native");
      const { thread: parent } = yield* runsOf(childId);
      // The parent is itself a delegate, which the usual reporting rules would skip.
      const asSubagentOf = (id: ThreadId, parentThreadId: ThreadId) => ({
        type: "thread.created" as const,
        id: EventId.make(`event:created:${id}`),
        threadId: id,
        occurredAt: now,
        payload: {
          ...parent,
          id,
          title: "Audit",
          reportTo: undefined,
          lineage: {
            parentThreadId,
            relationshipToParent: "subagent" as const,
            rootThreadId: ownerId,
          },
        },
      });
      yield* (yield* EventSink.EventSinkV2).write({ events: [asSubagentOf(nativeId, childId)] });
      let update = 0;
      const show = (
        routerHold: ClaudeKeepWarmHold | null,
        status: "running" | "cancelled" = "running",
      ) =>
        Effect.gen(function* () {
          const at = yield* DateTime.now;
          update += 1;
          return {
            type: "turn-item.updated",
            id: EventId.make(`event:native:${update}`),
            threadId: childId,
            occurredAt: at,
            payload: {
              type: "subagent",
              id: TurnItemId.make("item:native"),
              threadId: childId,
              runId: parentRun.id,
              nodeId: subagentId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 0,
              status,
              title: "Audit",
              startedAt: now,
              completedAt: null,
              updatedAt: at,
              subagentId,
              origin: "provider_native",
              driver: ProviderDriverKind.make("claudeAgent"),
              providerInstanceId: instanceId,
              childThreadId: nativeId,
              prompt: "Audit the change.",
              result: null,
              routerHold,
            },
          } satisfies OrchestrationV2DomainEvent;
        });
      const notices = Effect.map(runsOf(childId), ({ messages, runs }) =>
        messages
          .filter(({ notification }) => notification?.source.kind === "delegated_task")
          .map((message) => ({
            text: message.text,
            wait: message.notification?.wait,
            status: runs.find((run) => run.userMessageId === message.id)?.status,
          })),
      );
      const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 5 }));
      const wait = { ...stall(resetAt), subagentThreadId: nativeId };
      const held = { ...wait, kind: "pin" as const };
      // Through the reactor's own subscription, whose filter once dropped these updates.
      yield* Effect.scoped(
        Effect.gen(function* () {
          const events = yield* (yield* Orchestrator.OrchestratorV2).domainEventsFromNow();
          const sent = (count: number) =>
            events.pipe(
              Stream.filter((event) => event.type === "run.created"),
              Stream.take(count),
              Stream.runDrain,
              Effect.forkScoped,
            );
          const [first, second] = [yield* sent(1), yield* sent(2)];
          yield* (yield* ReportToNotices.ReportToNotices).start();
          const sink = yield* EventSink.EventSinkV2;
          const poll = Effect.fnUntraced(function* (hold: ClaudeKeepWarmHold | null) {
            yield* sink.write({ events: [yield* show(hold)] });
          });
          yield* poll(wait);
          // The router moves its next check.
          yield* poll({ ...wait, releaseAt: DateTime.formatIso(DateTime.add(now, { hours: 1 })) });
          // A notice is dropped if its wait ends before it is sent.
          yield* Fiber.join(first);
          // One poll misses the row, then the wait ends and another begins.
          for (const hold of [null, wait, null, held]) yield* poll(hold);
          yield* Fiber.join(second);
        }),
      );
      expect(yield* notices).toMatchObject([
        { wait: "stalled", status: "queued" },
        { wait: "held", status: "queued" },
      ]);
      expect((yield* notices)[0]!.text).toContain('Your built-in subagent in Thread "Audit"');
      expect((yield* notices)[0]!.text).toContain("claude3");
      yield* TestClock.adjust(46_000);
      expect((yield* notices).map(({ status }) => status)).toEqual(["cancelled", "queued"]);

      // Restart recovery cancels the subagent and leaves its last hold on the row.
      yield* observe(yield* show(held, "cancelled"));
      yield* TestClock.adjust(46_000);
      expect((yield* notices).map(({ status }) => status)).toEqual(["cancelled", "cancelled"]);
    }),
  ).pipe(Effect.provide(layerFor())),
);

// Fork audit, Dec 22, 2026: the 30 tries ended after about 12 minutes, so a report to a machine
// that slept longer never arrived.
it.effect("reaches a linked owner whose machine slept for hours", () => {
  const peer: Peer = { online: false, calls: [] };
  return Effect.scoped(
    Effect.gen(function* () {
      const { reportTo } = yield* linkedChild("claude");
      const messageId = MessageId.make("message:report-to:slept");
      yield* (yield* RemoteReport.RemoteReportToDelivery).enqueue({ id: childId }, reportTo, {
        send: { messageId, text: "Done", outcome: "completed", summary: "Done" },
      });
      for (let step = 0; step < 8 * 12; step++) yield* TestClock.adjust(5 * MINUTE_MS);
      peer.online = true;
      yield* TestClock.adjust(5 * MINUTE_MS);
      yield* (yield* EffectOutbox.EffectOutboxV2).awaitSettled(
        EffectOutbox.peerReportEffectPrefix(reportTo, "send") + messageId,
      );
      expect(peer.calls).toMatchObject([{ notice: { messageId } }]);
    }),
  ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { peer })));
});

// Fork audit, Dec 22, 2026: a linked owner's notices kept one id per run, so the outbox dropped the
// notice of a second wait as a duplicate of the first.
it.effect.each([
  { link: "up", first: true },
  { link: "down at the first deadline", first: false },
])("tells a linked owner about a second wait in the same run, link $link", ({ first }) => {
  const peer: Peer = { online: first, calls: [] };
  return Effect.scoped(
    Effect.gen(function* () {
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const { noticeId, wait, effectId } = yield* linkedChild("claude");
      yield* wait(true);
      yield* TestClock.adjust(15 * MINUTE_MS);
      if (first) yield* outbox.awaitSettled(effectId("send"));
      else yield* TestClock.adjust(MINUTE_MS);
      yield* wait(false);
      yield* TestClock.adjust(46_000);
      yield* wait(true, "item:peer-again");
      peer.online = true;
      yield* TestClock.adjust(5 * MINUTE_MS);
      yield* outbox.awaitSettled(effectId("cancel"));
      yield* TestClock.adjust(10 * MINUTE_MS);
      yield* outbox.awaitSettled(effectId("send", 2));
      // A first notice that never got through is dropped, not sent next to the second one.
      expect(peer.calls).toMatchObject([
        ...(first ? [{ notice: { messageId: noticeId(1) } }] : []),
        { cancel: noticeId(1) },
        { notice: { messageId: noticeId(2) } },
      ]);
    }),
  ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { peer })));
});

// Found in review: counting generations from the outbox gave a wait that was briefly another kind
// a second notice next to its first one, which was still waiting to go out.
it.effect("tells a linked owner once about a wait that was briefly another kind", () => {
  const peer: Peer = { online: true, calls: [] };
  return Effect.scoped(
    Effect.gen(function* () {
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const { run, claude, messageId, wait, effectId } = yield* linkedChild("claude");
      const held = { ...claude, kind: "pin" as const };
      yield* wait(true);
      yield* TestClock.adjust(2 * MINUTE_MS);
      yield* wait(false);
      yield* observe(yield* waitItem(run, "item:held", held));
      yield* TestClock.adjust(30_000);
      yield* observe(yield* waitItem(run, "item:held", held, "completed"));
      yield* wait(true, "item:peer-again");
      yield* TestClock.adjust(13 * MINUTE_MS);
      yield* outbox.awaitSettled(effectId("send"));
      yield* TestClock.adjust(5 * MINUTE_MS);
      yield* outbox.awaitSettled(effectId("send", 3));
      expect(peer.calls).toMatchObject([{ notice: { messageId } }]);
    }),
  ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { peer })));
});

// Found in review: an account change ends no wait item, so the replaced notice stayed and later hid
// the return to its account.
it.effect("tells a linked owner when a hold returns to an earlier account", () => {
  const peer: Peer = { online: true, calls: [] };
  return Effect.scoped(
    Effect.gen(function* () {
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const { run, claude, reportTo } = yield* linkedChild("claude");
      const held = (account: string) => ({ ...claude, kind: "pin" as const, account });
      for (const [account, minutes] of [
        ["claude3", 5],
        ["claude4", 1],
        ["claude3", 19],
        ["claude4", 15],
      ] as const) {
        yield* observe(yield* waitItem(run, "item:held", held(account)));
        yield* TestClock.adjust(minutes * MINUTE_MS);
      }
      const { messageId } = claudeHoldNoticeIds(childId, run.id, held("claude4"), 4);
      yield* outbox.awaitSettled(EffectOutbox.peerReportEffectPrefix(reportTo, "send") + messageId);
      expect(peer.calls.at(-1)).toMatchObject({ notice: { messageId } });
    }),
  ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { peer })));
});

// Fork audit, Dec 22, 2026: the check that drops an ended wait's notice was lost with a restart.
it.effect("cancels a linked owner's notice of a wait that ended in a restart", () => {
  const peer: Peer = { online: true, calls: [] };
  return Effect.scoped(
    Effect.gen(function* () {
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const { messageId, wait, effectId } = yield* linkedChild("claude");
      yield* wait(true);
      yield* TestClock.adjust(15 * MINUTE_MS);
      yield* outbox.awaitSettled(effectId("send"));
      yield* wait(false, "item:peer", record);
      yield* (yield* ReportToNotices.ReportToNotices).recover();
      yield* TestClock.adjust(46_000);
      yield* outbox.awaitSettled(effectId("cancel"));
      expect(peer.calls.slice(1)).toMatchObject([{ cancel: messageId }]);
    }),
  ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { peer })));
});

const prepareOwnerPrompt = Effect.gen(function* () {
  yield* sendTo(ownerId, "user-prompt");
  const owner = yield* runsOf(ownerId);
  const now = yield* DateTime.now;
  const started = {
    ...runFor(owner.runs, "user-prompt")!,
    status: "running" as const,
    startedAt: now,
  };
  yield* record({
    type: "run.updated",
    id: EventId.make("event:owner-running"),
    threadId: ownerId,
    runId: started.id,
    occurredAt: now,
    payload: started,
  });
  return yield* prepareQueuedAgentReportDelivery({
    store: yield* ProjectionStore.ProjectionStoreV2,
    sink: yield* EventSink.EventSinkV2,
    ids: yield* IdAllocator.IdAllocatorV2,
    run: started,
    message: owner.messages.find(({ id }) => id === started.userMessageId)!,
    providerText: "Update user-prompt",
    leadPrefix: "",
    includeQueuedReports: false,
  });
});

it.effect.each([true, false])("keeps an early wait out of the next turn (ended: %s)", (ended) =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      const run = yield* childRun("held");
      const hold = stall(DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 5 })));
      yield* observe(yield* waitItem(run, "item:local", hold));
      if (ended) yield* record(yield* waitItem(run, "item:local", hold, "completed"));
      yield* (yield* ReportToNotices.ReportToNotices).recover();
      yield* TestClock.adjust(MINUTE_MS);
      const prepared = yield* prepareOwnerPrompt;
      expect(prepared).toBeUndefined();
      expect((yield* ownerNotices).map(({ run }) => run.status)).toEqual([
        ended ? "cancelled" : "queued",
      ]);
    }),
  ).pipe(
    Effect.provide(
      Layer.merge(layerFor(), IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer))),
    ),
  ),
);

// fork.5 audit, Dec 10, 2026: cancellation did not cross machines, so a peer owner still got a
// stall notice 15 minutes after a short stall ended (router rule wait-reports).
it.effect.each(["claude", "codex"] as const)(
  "tells a linked owner about a %s wait when it is due and cancels the notice when it ends",
  (kind) => {
    const peer: Peer = { online: true, calls: [] };
    return Effect.scoped(
      Effect.gen(function* () {
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const { messageId, wait, effectId } = yield* linkedChild(kind);
        yield* wait(true);
        yield* TestClock.adjust(14 * MINUTE_MS);
        expect(peer.calls).toEqual([]);
        // The link is down at the deadline: a wait that goes on is reported once it is back.
        peer.online = false;
        yield* TestClock.adjust(2 * MINUTE_MS);
        peer.online = true;
        yield* TestClock.adjust(MINUTE_MS);
        yield* outbox.awaitSettled(effectId("send"));
        expect(peer.calls).toMatchObject([{ notice: { messageId, flushAfterMs: 0 } }]);

        yield* wait(false);
        if (kind === "claude") {
          // Within the poll grace the same wait can come back, so nothing is cancelled yet.
          expect(Option.isNone(yield* outbox.get(effectId("cancel")))).toBe(true);
          yield* TestClock.adjust(46_000);
        }
        yield* outbox.awaitSettled(effectId("cancel"));
        expect(peer.calls.slice(1)).toMatchObject([{ cancel: messageId }]);
      }),
    ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { peer })));
  },
);

// fork.5 audit, Dec 10, 2026: one failed domain event stream stopped timed FYIs for good.
it.effect("resubscribes after the event stream fails and catches up on the gap", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* (yield* FyiFlush.FyiFlush).start();
      // Sent while the watch is down: only the catch-up can arm its timer.
      yield* sendTo(ownerId, "gap-fyi", { inbox: true, flushInMs: 5 * MINUTE_MS });
      yield* TestClock.adjust(5 * MINUTE_MS);
      expect(runFor((yield* runsOf(ownerId)).runs, "gap-fyi")?.status).toBe("starting");
      // Sent after resubscribing, to a thread nothing armed yet: only the live stream sees it.
      yield* sendTo(childId, "live-fyi", { inbox: true, flushInMs: 2 * MINUTE_MS });
      yield* TestClock.adjust(2 * MINUTE_MS);
      expect(runFor((yield* runsOf(childId)).runs, "live-fyi")?.status).toBe("starting");
    }),
  ).pipe(Effect.provide(layerFor(undefined, codexAdapter, { failFirstStream: true }))),
);

it.effect("tells a busy owner about a failure at its next tool boundary", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* sendTo(ownerId, "owner-work");
      const run = yield* childRun("failing-work");
      const now = yield* DateTime.now;
      const failed = {
        id: EventId.make("event:busy-failed"),
        type: "run.updated",
        threadId: childId,
        runId: run.id,
        occurredAt: now,
        payload: { ...run, status: "failed", startedAt: now, completedAt: now },
      } satisfies OrchestrationV2DomainEvent;
      yield* (yield* EventSink.EventSinkV2).write({ events: [failed] });
      yield* (yield* ReportToNotices.ReportToNotices).handle(failed);
      const failure = (yield* ownerNotices).find(({ message }) =>
        message.text.includes("failed its turn"),
      );
      expect(failure?.run).toMatchObject({ status: "queued" });
      expect(failure?.run.inboxOnly).toBeUndefined();
      expect(failure?.run.inboxFlushAt).toBeUndefined();
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect("starts one turn when a stopped queue of timed FYIs is resumed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* (yield* FyiFlush.FyiFlush).start();
      const engine = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      yield* sendTo(ownerId, "timed-fyi", { inbox: true, flushInMs: MINUTE_MS });
      const fyi = runFor((yield* runsOf(ownerId)).runs, "timed-fyi")!;
      // Stop holds the queue, which here is only the timed FYI.
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:stopped"),
            type: "run.updated",
            threadId: ownerId,
            runId: fyi.id,
            occurredAt: yield* DateTime.now,
            payload: { ...fyi, queueHeld: true },
          },
        ],
      });
      yield* TestClock.adjust(MINUTE_MS);
      expect(runFor((yield* runsOf(ownerId)).runs, "timed-fyi")).toMatchObject({
        status: "queued",
        queueHeld: true,
      });
      yield* engine.dispatch({
        type: "queue.resume",
        commandId: CommandId.make("resume:owner"),
        threadId: ownerId,
      });
      yield* TestClock.adjust(1);
      const after = yield* runsOf(ownerId);
      expect(runFor(after.runs, "timed-fyi")?.status).toBe("starting");
      expect(after.runs.filter((run) => run.status === "starting")).toHaveLength(1);
    }),
  ).pipe(Effect.provide(layerFor())),
);

// The watch forgets a thread once a prompt takes its last timed FYI.
it.effect.each([
  { refused: true, expected: "starting" },
  { refused: false, expected: "queued" },
])(
  "keeps the deadline of an FYI whose prompt was refused, not of an unconfirmed one ($refused)",
  ({ refused, expected }) =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* setup;
        yield* (yield* FyiFlush.FyiFlush).start();
        yield* sendTo(ownerId, "timed-fyi", { inbox: true, flushInMs: 15 * MINUTE_MS });
        yield* sendTo(ownerId, "user-work");
        const sink = yield* EventSink.EventSinkV2;
        const { messages, runs } = yield* runsOf(ownerId);
        const starting = runFor(runs, "user-work")!;
        const now = yield* DateTime.now;
        const updateRun = (payload: OrchestrationV2Run) =>
          sink.write({
            events: [
              {
                id: EventId.make(`event:${payload.status}`),
                type: "run.updated",
                threadId: ownerId,
                runId: payload.id,
                occurredAt: now,
                payload,
              },
            ],
          });
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const running = { ...starting, status: "running" as const, startedAt: now };
        yield* updateRun(running);
        const ids = yield* IdAllocator.IdAllocatorV2;
        const prepare = (sizedHandoff: boolean) =>
          prepareQueuedAgentReportDelivery({
            sizedHandoff,
            store,
            sink,
            ids,
            run: running,
            message: messages.find((message) => message.id === "user-work")!,
            providerText: "Update user-work",
            leadPrefix: "",
            includeQueuedReports: false,
          });
        expect(yield* prepare(true)).toBeUndefined();
        yield* prepare(false);
        yield* TestClock.adjust(MINUTE_MS);
        const lead = (yield* runsOf(ownerId)).runs.find((run) => run.id === starting.id)!;
        expect(lead.queuedBatchMembers).toHaveLength(1);
        yield* updateRun({
          ...lead,
          status: "failed",
          completedAt: now,
          ...(refused ? { queuedBatchPromptRejected: true as const } : {}),
        });
        yield* TestClock.adjust(13 * MINUTE_MS);
        expect(runFor((yield* runsOf(ownerId)).runs, "timed-fyi")?.status).toBe("queued");
        yield* TestClock.adjust(MINUTE_MS);
        expect(runFor((yield* runsOf(ownerId)).runs, "timed-fyi")?.status).toBe(expected);
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(
          layerFor(),
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
        ),
      ),
    ),
);

it.effect("retries a flush a held queue refused, under a new command id", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      const fyi = yield* FyiFlush.FyiFlush;
      const sink = yield* EventSink.EventSinkV2;
      yield* sendTo(ownerId, "timed-fyi", { inbox: true, flushInMs: MINUTE_MS });
      yield* sendTo(ownerId, "user-work");
      const userRun = runFor((yield* runsOf(ownerId)).runs, "user-work")!;
      const now = yield* DateTime.now;
      const setUserRun = (status: "queued" | "cancelled", id: string) =>
        sink.write({
          events: [
            {
              id: EventId.make(id),
              type: "run.updated",
              threadId: ownerId,
              runId: userRun.id,
              occurredAt: now,
              payload: {
                ...userRun,
                status,
                queueHeld: status === "queued" ? true : undefined,
                startedAt: null,
                completedAt: status === "cancelled" ? now : null,
              },
            },
          ],
        });
      // A stopped thread's held queue wins the race, so the flush is refused.
      yield* setUserRun("queued", "event:held");
      expect(yield* fyi.flush(ownerId)).toBe(false);
      yield* setUserRun("cancelled", "event:released");
      yield* TestClock.adjust(MINUTE_MS);
      expect(yield* fyi.flush(ownerId)).toBe(true);
      expect(runFor((yield* runsOf(ownerId)).runs, "timed-fyi")?.status).toBe("starting");
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect("keeps questions immediate and times failures by their own delay", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      const notices = yield* ReportToNotices.ReportToNotices;
      const now = yield* DateTime.now;
      const run = yield* childRun("failing-work");
      const sink = yield* EventSink.EventSinkV2;
      const failed = {
        id: EventId.make("event:failed"),
        type: "run.updated",
        threadId: childId,
        runId: run.id,
        occurredAt: now,
        payload: { ...run, status: "failed", startedAt: now, completedAt: now },
      } satisfies OrchestrationV2DomainEvent;
      yield* sink.write({ events: [failed] });
      yield* notices.handle(failed);
      const failure = (yield* ownerNotices).find(({ message }) =>
        message.text.includes("failed its turn"),
      );
      expect(failure?.run).toMatchObject({ status: "queued", inboxOnly: true });
      expect(DateTime.toEpochMillis(failure!.run.inboxFlushAt!)).toBe(
        DateTime.toEpochMillis(now) + 2 * MINUTE_MS,
      );
      const request = {
        id: RuntimeRequestId.make("request:question"),
        nodeId: NodeId.make("node:question"),
        providerTurnId: null,
        nativeRequestRef: null,
        kind: "user_input",
        status: "pending",
        responseCapability: { type: "message" },
        createdAt: now,
        resolvedAt: null,
      } satisfies OrchestrationV2RuntimeRequest;
      yield* notices.handle({
        id: EventId.make("event:question"),
        type: "runtime-request.updated",
        threadId: childId,
        occurredAt: now,
        payload: request,
      });
      const question = (yield* ownerNotices).find(({ message }) =>
        message.text.includes("is waiting for a person"),
      );
      expect(question!.run.inboxOnly).toBeUndefined();
      expect(question!.run.status).toBe("starting");
    }),
  ).pipe(Effect.provide(layerFor({ failureMinutes: 2, holdMinutes: 15 }))),
);

it.effect("sends a notice at once when its kind's delay is zero", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      const run = yield* childRun("zero-delay");
      const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 1 }));
      yield* observe(yield* waitItem(run, "item:zero", stall(resetAt)));
      const [notice] = yield* ownerNotices;
      expect(notice!.run.inboxOnly).toBeUndefined();
      expect(notice!.run.status).toBe("starting");
    }),
  ).pipe(Effect.provide(layerFor({ failureMinutes: 1, holdMinutes: 0 }))),
);

// Codex owner with no other work: only the deadline watcher can wake it.
it.effect("starts one turn when a move pending at the deadline is cleared", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      yield* (yield* FyiFlush.FyiFlush).start();
      const engine = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      yield* sendTo(ownerId, "timed-fyi", { inbox: true, flushInMs: MINUTE_MS });
      const owner = (yield* engine.getThreadProjection(ownerId)).thread;
      const now = yield* DateTime.now;
      const withHandoff = (id: string, handoff: typeof owner.handoff) =>
        sink.write({
          events: [
            {
              id: EventId.make(id),
              type: "thread.metadata-updated",
              threadId: ownerId,
              occurredAt: now,
              payload: { ...owner, handoff },
            },
          ],
        });
      yield* withHandoff("event:handoff", {
        state: "pending",
        handoffId: "handoff-1",
        environmentId: EnvironmentId.make("environment:other"),
        label: "Other machine",
      });
      const before = yield* sink.latestSequence();
      yield* TestClock.adjust(MINUTE_MS);
      // The refusal writes nothing and leaves the FYI timed.
      expect(yield* sink.latestSequence()).toBe(before);
      expect(runFor((yield* runsOf(ownerId)).runs, "timed-fyi")).toMatchObject({
        status: "queued",
        inboxOnly: true,
      });
      yield* withHandoff("event:handoff-cleared", undefined);
      yield* TestClock.adjust(1);
      const after = yield* runsOf(ownerId);
      expect(runFor(after.runs, "timed-fyi")?.status).toBe("starting");
      expect(after.runs.filter((run) => run.status === "starting")).toHaveLength(1);
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect("does not start anything when a flush command replays against a held queue", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      const engine = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      yield* sendTo(ownerId, "timed-fyi", { inbox: true, flushInMs: MINUTE_MS });
      const lead = runFor((yield* runsOf(ownerId)).runs, "timed-fyi")!;
      const flush = {
        type: "queued-run.start" as const,
        commandId: CommandId.make("server:fyi-flush:replayed"),
        threadId: ownerId,
        runId: lead.id,
        inboxFlush: true as const,
      };
      yield* engine.dispatch(flush);
      const started = runFor((yield* runsOf(ownerId)).runs, "timed-fyi")!;
      expect(started.status).toBe("starting");
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:lead-done"),
            type: "run.updated",
            threadId: ownerId,
            runId: started.id,
            occurredAt: now,
            payload: { ...started, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });
      yield* sendTo(ownerId, "user-work");
      const userRun = runFor((yield* runsOf(ownerId)).runs, "user-work")!;
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:user-held"),
            type: "run.updated",
            threadId: ownerId,
            runId: userRun.id,
            occurredAt: now,
            payload: { ...userRun, status: "queued", queueHeld: true, startedAt: null },
          },
        ],
      });
      yield* engine.dispatch(flush);
      const after = yield* runsOf(ownerId);
      expect(after.runs.filter((run) => run.status === "starting")).toEqual([]);
      expect(runFor(after.runs, "user-work")).toMatchObject({ status: "queued", queueHeld: true });
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect("finds a run's wait notices by a message-id range, not the owner's history", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const plan = yield* sentClaudeWaitNoticesQuery(sql, childId, RunId.make("run:plan"), true);
    const detail = plan.map((row) => String(row.detail)).join("\n");
    expect(detail).toMatch(/message_id>\? AND message_id<\?/);
  }).pipe(Effect.provide(layerDatabase)),
);

it.effect("does not reuse an earlier owner's wait notice id after the owner changes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setup;
      const engine = yield* Orchestrator.OrchestratorV2;
      yield* engine.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:second-owner"),
        projectId: ProjectId.make("project:fyi"),
        threadId: ThreadId.make("thread:second-owner"),
        title: "Second owner",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const run = yield* childRun("rebound");
      const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 1 }));
      yield* observe(yield* waitItem(run, "item:rebound", stall(resetAt)));
      yield* engine.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("rebind:child"),
        threadId: childId,
        reportTo: { threadId: ThreadId.make("thread:second-owner") },
      });
      yield* observe(yield* waitItem(run, "item:rebound-2", stall(resetAt)));
      const second = yield* runsOf(ThreadId.make("thread:second-owner"));
      expect(
        second.messages.filter((message) => message.id.startsWith("message:hold:")),
      ).toHaveLength(1);
    }),
  ).pipe(Effect.provide(layerFor())),
);

it("resolves delays globally with a whole-value project override", () => {
  expect(decodeDelays({})).toEqual(DEFAULT_FYI_FLUSH_DELAYS);
  const settings = {
    ...DEFAULT_SERVER_SETTINGS,
    fyiFlushDelays: { failureMinutes: 3, holdMinutes: 20 },
    projectSettingsOverrides: {
      "project:quiet": { fyiFlushDelays: { failureMinutes: 0.5, holdMinutes: 60 } },
    },
  };
  expect(resolveFyiFlushDelayMs(DEFAULT_SERVER_SETTINGS, "project:any", "hold")).toBe(
    15 * MINUTE_MS,
  );
  expect(resolveFyiFlushDelayMs(settings, "project:any", "failure")).toBe(3 * MINUTE_MS);
  expect(resolveFyiFlushDelayMs(settings, "project:quiet", "failure")).toBe(30_000);
  expect(resolveFyiFlushDelayMs(settings, "project:quiet", "hold")).toBe(60 * MINUTE_MS);
});

const reviewerId = ThreadId.make("thread:reviewer");
const sourceId = ThreadId.make("thread:source");

/** Two sources and two listeners: the reviewer waits an hour, the owner only for its next turn. */
const setupSubscriptions = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* setup;
  for (const threadId of [reviewerId, sourceId])
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${threadId}`),
      projectId: ProjectId.make("project:fyi"),
      threadId,
      title: threadId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
  yield* orchestrator.dispatch({
    type: "thread.metadata.update",
    commandId: CommandId.make("subscribe:reviewer"),
    threadId: reviewerId,
    subscribeTo: [{ threadId: childId }, { threadId: sourceId }],
    subscriptionDeliverWithinMinutes: 60,
  });
  yield* orchestrator.dispatch({
    type: "thread.metadata.update",
    commandId: CommandId.make("subscribe:owner"),
    threadId: ownerId,
    subscribeTo: [{ threadId: sourceId }],
  });
  yield* (yield* FyiFlush.FyiFlush).start();
});

const finishSourceTurn = (
  threadId: ThreadId,
  id: string,
  status: "completed" | "failed" | "interrupted" = "completed",
) =>
  Effect.gen(function* () {
    yield* sendTo(threadId, id);
    const run = runFor((yield* runsOf(threadId)).runs, id)!;
    const now = yield* DateTime.now;
    yield* observe({
      type: "run.updated",
      id: EventId.make(`event:${id}:completed`),
      threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status, startedAt: now, completedAt: now },
    });
    yield* TestClock.adjust(1);
    return run.id;
  });

const statuses = (threadId: ThreadId) =>
  Effect.map(runsOf(threadId), ({ runs }) => runs.map((run) => run.status));

it.effect("wakes a subscriber once, an hour after the first of its reports", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setupSubscriptions;
      const first = yield* finishSourceTurn(childId, "first");
      yield* TestClock.adjust(59 * MINUTE_MS);
      yield* finishSourceTurn(sourceId, "second");
      expect(yield* statuses(reviewerId)).toEqual(["queued", "queued"]);
      yield* TestClock.adjust(MINUTE_MS);
      const reviewer = yield* runsOf(reviewerId);
      const lead = reviewer.runs.find((run) => run.status === "starting")!;
      expect(lead.userMessageId).toContain(first);
      const message = reviewer.messages.find(({ id }) => id === lead.userMessageId)!;
      expect(queuedAgentReportBatch(reviewer, lead, message)).toHaveLength(1);
      // The listener without a deadline keeps its report for its next turn.
      yield* TestClock.adjust(240 * MINUTE_MS);
      const waiting = (yield* runsOf(ownerId)).runs.filter((run) =>
        isSubscriptionNotice(run.userMessageId),
      );
      expect(waiting).toHaveLength(1);
      expect(waiting[0]).toMatchObject({ status: "queued", inboxOnly: true });
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect.each(["removed", "archived", "above the reviewer's mode"] as const)(
  "drops unread reports of a source that is %s, without a turn or an issue on the source",
  (change) =>
    Effect.scoped(
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        yield* setupSubscriptions;
        yield* finishSourceTurn(sourceId, "unread");
        const commandId = CommandId.make(`revoke:${change}`);
        yield* change === "removed"
          ? orchestrator.dispatch({
              type: "thread.metadata.update",
              commandId,
              threadId: reviewerId,
              subscribeTo: [{ threadId: childId }],
            })
          : change === "archived"
            ? orchestrator.dispatch({ type: "thread.archive", commandId, threadId: sourceId })
            : orchestrator.dispatch({
                type: "thread.runtime-mode.set",
                commandId,
                threadId: reviewerId,
                runtimeMode: "approval-required",
              });
        yield* TestClock.adjust(60 * MINUTE_MS);
        expect(yield* statuses(reviewerId)).toEqual(["cancelled"]);
        const { turnItems } = yield* runsOf(sourceId);
        expect(turnItems.some((item) => item.title === "Report delivery issue")).toBe(false);
      }),
    ).pipe(Effect.provide(layerFor())),
);

it.effect.each([
  ["settled", "reopened"],
  ["settled", "pinned"],
  ["snoozed", "past its snooze"],
  ["snoozed", "pinned"],
] as const)("keeps a quiet review waiting while its thread is %s until it is %s", ([state, end]) =>
  Effect.scoped(
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      yield* setupSubscriptions;
      yield* finishSourceTurn(sourceId, "while-away");
      const commandId = CommandId.make(`${state}:reviewer`);
      yield* state === "settled"
        ? orchestrator.dispatch({ type: "thread.settle", commandId, threadId: reviewerId })
        : orchestrator.dispatch({
            type: "thread.snooze",
            commandId,
            threadId: reviewerId,
            snoozedUntil: DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 3 })),
          });
      yield* TestClock.adjust(120 * MINUTE_MS);
      // The cache-expiry check may ask for an early flush; it must not bring the thread back.
      expect(yield* (yield* FyiFlush.FyiFlush).flush(reviewerId)).toBe(false);
      expect(yield* statuses(reviewerId)).toEqual(["queued"]);
      if (end === "pinned")
        yield* orchestrator.dispatch({
          type: "thread.pin",
          commandId: CommandId.make("pin:reviewer"),
          threadId: reviewerId,
        });
      if (end === "reopened")
        yield* orchestrator.dispatch({
          type: "thread.unsettle",
          commandId: CommandId.make("reopen:reviewer"),
          threadId: reviewerId,
          reason: "user",
        });
      yield* TestClock.adjust(end === "past its snooze" ? 60 * MINUTE_MS : 1);
      expect(yield* statuses(reviewerId)).toEqual(["starting"]);
    }),
  ).pipe(Effect.provide(layerFor())),
);

it.effect.each(["at its deadline", "early, before the cache expires"] as const)(
  "lets another timed FYI wake a snoozed subscriber %s",
  (when) =>
    Effect.scoped(
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        yield* setupSubscriptions;
        yield* finishSourceTurn(sourceId, "while-snoozed");
        yield* orchestrator.dispatch({
          type: "thread.snooze",
          commandId: CommandId.make("snooze:reviewer"),
          threadId: reviewerId,
          // The early flush comes before a snooze end that precedes the notice's own deadline.
          snoozedUntil: DateTime.formatIso(
            DateTime.add(yield* DateTime.now, {
              milliseconds: when === "at its deadline" ? 540 * MINUTE_MS : 89.5 * MINUTE_MS,
            }),
          ),
        });
        yield* sendTo(reviewerId, "failure", {
          inbox: true,
          flushInMs: 90 * MINUTE_MS,
          // Unlike a direct message, a notice leaves the snooze in place.
          notice: true,
        });
        yield* TestClock.adjust(89 * MINUTE_MS);
        expect(yield* statuses(reviewerId)).toEqual(["queued", "queued"]);
        if (when === "at its deadline") yield* TestClock.adjust(MINUTE_MS);
        else expect(yield* (yield* FyiFlush.FyiFlush).flush(reviewerId)).toBe(true);
        expect(runFor((yield* runsOf(reviewerId)).runs, "failure")?.status).toBe("starting");
      }),
    ).pipe(Effect.provide(layerFor())),
);

it.effect.each([
  "subscribed",
  "resubscribed",
  "two turns",
  "failure",
  "busy failure",
  "busy batch failure",
  "busy stop",
  "expired failure",
  "timed failure",
  "timed changed failure",
  "timed completion",
  "timed snoozed",
  "unsubscribe",
] as const)("rechecks a subscriber's unread owner report at delivery (%s)", (mode) =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* setupSubscriptions;
      const engine = yield* Orchestrator.OrchestratorV2;
      yield* engine.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("subscribe:also-owner"),
        threadId: ownerId,
        subscribeTo: [{ threadId: childId }],
        ...(mode.startsWith("timed") || mode === "unsubscribe"
          ? { subscriptionDeliverWithinMinutes: 5 }
          : {}),
      });
      if (mode === "busy batch failure") {
        yield* engine.dispatch({
          type: "message.dispatch",
          threadId: ownerId,
          commandId: CommandId.make("owner-work"),
          messageId: MessageId.make("owner-work"),
          text: "Update",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "mcp",
        });
      } else if (mode.startsWith("busy")) yield* sendTo(ownerId, "owner-work");
      const id = yield* finishSourceTurn(
        childId,
        "shared",
        mode === "busy stop" ? "interrupted" : mode.endsWith("failure") ? "failed" : "completed",
      );
      if (mode === "two turns") yield* finishSourceTurn(childId, "second");
      if (mode === "unsubscribe") {
        yield* engine.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("unsubscribe:owner"),
          threadId: ownerId,
          subscribeTo: [],
        });
        yield* TestClock.adjust(6 * MINUTE_MS);
        expect(yield* statuses(ownerId)).toEqual(["queued"]);
        expect((yield* prepareOwnerPrompt)?.blocks[0]).toContain("which reports to you");
        return;
      }
      yield* engine.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("clear:owner"),
        threadId: childId,
        reportTo: null,
      });
      if (
        mode === "timed changed failure" ||
        mode === "timed completion" ||
        mode === "timed snoozed"
      ) {
        yield* engine.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("later-deadline"),
          threadId: ownerId,
          subscriptionDeliverWithinMinutes: 60,
        });
      }
      if (mode === "timed completion" || mode === "timed snoozed") {
        if (mode === "timed snoozed")
          yield* engine.dispatch({
            type: "thread.snooze",
            commandId: CommandId.make("snooze:owner"),
            threadId: ownerId,
            snoozedUntil: DateTime.formatIso(DateTime.add(yield* DateTime.now, { minutes: 10 })),
          });
        yield* TestClock.adjust((mode === "timed snoozed" ? 9 : 4) * MINUTE_MS);
        expect(yield* statuses(ownerId)).toEqual(["queued"]);
        yield* TestClock.adjust(MINUTE_MS);
        const sent = (yield* ownerNotices).filter(({ run }) => run.status === "starting");
        expect(sent).toHaveLength(1);
        expect(sent[0]!.message.text).toContain("quiet review");
        return;
      }
      if (mode.startsWith("busy")) {
        const owner = yield* runsOf(ownerId);
        const work = runFor(owner.runs, "owner-work")!;
        const notice = (yield* ownerNotices)[0]!;
        expect(notice.run).toMatchObject({ status: "queued" });
        const now = yield* DateTime.now;
        if (mode === "busy batch failure") {
          const store = yield* ProjectionStore.ProjectionStoreV2;
          const run = { ...work, status: "running" as const, startedAt: now };
          const message = owner.messages.find((m) => m.id === work.userMessageId)!;
          expect(queuedAgentReportBatch(owner, run, message)).toHaveLength(1);
          yield* prepareQueuedAgentReportDelivery({
            store,
            sink: yield* EventSink.EventSinkV2,
            ids: yield* IdAllocator.IdAllocatorV2,
            run,
            message,
            providerText: message.text,
            leadPrefix: "",
            includeQueuedReports: true,
          });
          const failure = yield* store.getTurnItem({
            threadId: childId,
            itemId: reportToDeliveryFailureItemId(notice.message.id),
          });
          expect(failure).toBeNull();
        }
        yield* record({
          type: "run.updated",
          id: EventId.make("event:owner-finished"),
          threadId: ownerId,
          runId: work.id,
          occurredAt: now,
          payload: { ...work, status: "completed", startedAt: now, completedAt: now },
        });
      }
      if (mode === "resubscribed") {
        for (const subscribeTo of [[], [{ threadId: childId }]]) {
          yield* engine.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make(`resubscribe:${subscribeTo.length}`),
            threadId: ownerId,
            subscribeTo,
          });
        }
      }
      if (mode === "expired failure" || mode.startsWith("timed")) {
        yield* TestClock.adjust(2 * MINUTE_MS);
        const pending = (yield* runsOf(ownerId)).runs.filter((run) => run.status !== "cancelled");
        expect(pending.map((run) => run.status)).toEqual(["queued"]);
        if (mode.startsWith("timed")) {
          yield* TestClock.adjust(3 * MINUTE_MS);
          const started = (yield* runsOf(ownerId)).runs.filter((run) => run.status === "starting");
          expect(started.map((run) => run.userMessageId)).toEqual([pending[0]!.userMessageId]);
          expect(isSubscriptionNotice(pending[0]!.userMessageId)).toBe(true);
          return;
        }
      }
      const prepared = yield* prepareOwnerPrompt;
      if (mode === "resubscribed") {
        expect(prepared).toBeUndefined();
        return;
      }
      expect(prepared?.blocks).toHaveLength(1);
      expect(prepared?.blocks[0]).toContain("quiet review");
      expect(prepared?.blocks[0]).toContain(mode === "two turns" ? "finished 2 turns" : id);
    }),
  ).pipe(
    Effect.provide(
      Layer.merge(layerFor(), IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer))),
    ),
  ),
);

it.effect.each([false, true])(
  "keeps one subscription run when a settle notice outlives ownership (read=%s)",
  (read) =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* setupSubscriptions;
        const engine = yield* Orchestrator.OrchestratorV2;
        const store = yield* ProjectionStore.ProjectionStoreV2;
        yield* engine.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("subscribe:also-owner"),
          threadId: ownerId,
          subscribeTo: [{ threadId: childId }],
        });
        yield* engine.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("settle:owner"),
          threadId: childId,
          reportTo: { threadId: ownerId, on: "settle" },
        });
        if (!read) yield* sendTo(ownerId, "owner-work");
        yield* sendTo(childId, "done");
        yield* sendTo(childId, "cancelled");
        const [first, second] = (yield* runsOf(childId)).runs;
        const now = yield* DateTime.now;
        // Drive both reactions before the queue worker can start the second turn.
        for (const turn of [
          { ...first!, status: "completed" as const, startedAt: now },
          { ...second!, status: "cancelled" as const, queuePosition: null },
        ]) {
          const event = {
            type: "run.updated",
            id: EventId.make("event:" + turn.status),
            threadId: childId,
            runId: turn.id,
            occurredAt: now,
            payload: { ...turn, completedAt: now },
          } satisfies OrchestrationV2DomainEvent;
          yield* store.apply(event);
          yield* (yield* ReportToNotices.ReportToNotices).handle(event);
          if (read && turn.status === "completed") {
            expect((yield* prepareOwnerPrompt)?.blocks[0]).toContain("quiet review");
          }
        }
        const notices = yield* ownerNotices;
        expect(notices).toHaveLength(2);
        const original = notices.find(({ message }) => isSubscriptionNotice(message.id))!;
        expect(original.run.status).toBe(read ? "cancelled" : "queued");
        yield* engine.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("clear:owner"),
          threadId: childId,
          reportTo: null,
        });
        const work = runFor((yield* runsOf(ownerId)).runs, read ? "user-prompt" : "owner-work")!;
        yield* store.apply({
          type: "run.updated",
          id: EventId.make("event:owner-finished"),
          threadId: ownerId,
          runId: work.id,
          occurredAt: now,
          payload: { ...work, status: "completed", startedAt: now, completedAt: now },
        });
        yield* engine.resumeQueuedRuns;
        const owner = yield* runsOf(ownerId);
        const copies = owner.runs.filter((run) => run.userMessageId === original.message.id);
        expect(copies.map((run) => run.id)).toEqual([original.run.id]);
        expect(owner.messages.find((m) => m.id === original.message.id)?.runId).toBe(
          original.message.runId,
        );
        expect(owner.runs.filter((run) => run.status === "queued")).toHaveLength(read ? 0 : 1);
        if (read) return;
        const prepared = yield* prepareOwnerPrompt;
        expect(prepared?.blocks).toHaveLength(1);
        expect(prepared?.blocks[0]).toContain("quiet review");
      }),
    ).pipe(
      Effect.provide(
        Layer.merge(layerFor(), IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer))),
      ),
    ),
);
