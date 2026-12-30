import { limitRecoveryCommand } from "./UsageLimitRecoveryWorker.ts";
import { ROUTER_WORK_QUOTA_PAUSE } from "./RouterQuotaPause.fork.ts";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderTurnId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_THREAD_REPORT_ON,
  type ThreadReportTo,
} from "@t3tools/contracts/threadReportTo.fork";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ThreadSubscription } from "@t3tools/contracts/threadSubscriptions.fork";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { notificationTurnItem } from "@t3tools/provider-core/server/notification";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";
import * as Toolkit from "effect/ai/Toolkit";
import * as Deferred from "effect/Deferred";
import * as Schema from "effect/Schema";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import * as Struct from "effect/Struct";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as TestClock from "effect/testing/TestClock";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";

import * as SqlitePersistence from "../persistence/Sqlite.ts";

import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as Context from "effect/Context";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ServerSettings from "../serverSettings.ts";
import { subscriptionNoticeId } from "./SubscriptionNotice.fork.ts";
import { queuedAgentReportBatch } from "./QueuedRunOrder.ts";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import {
  REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX,
  reportToDeliveryFailureEvent,
  reportToHoldNoticePrefix,
} from "./ReportToDeliveryFailure.fork.ts";
import { codexHoldKey } from "./CodexHoldNotice.fork.ts";
import * as RemoteReport from "../peer/RemoteReportToDelivery.fork.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import { McpInvocationContext } from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import {
  peerSubscription,
  peerReportTo,
  peerReporters,
} from "../mcp/toolkits/thread/peerReportTo.fork.ts";
import {
  PeerReportersTool,
  PeerReportToTool,
  PeerSubscriptionTool,
} from "../peer/reportToProtocol.fork.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import { PeerMcpClient, PeerTransportFailure } from "../peer/PeerMcpClient.ts";
import * as FyiFlush from "./FyiFlush.fork.ts";
import { Registration } from "./LinkedSubscriptions.fork.ts";
import * as ReportToNotices from "./ReportToNotices.fork.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const instanceId = ProviderInstanceId.make("codex");
const layerRecovery = ProviderRuntimeRecovery.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
      ServerSettings.layerTest(),
    ),
  ),
);
const modelSelection = { instanceId, model: "test" };
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = ReportToNotices.layer.pipe(
  Layer.provide(layerDatabase),
  Layer.provideMerge(
    Layer.mergeAll(
      Layer.mock(RemoteReport.RemoteReportToDelivery)({ start: () => Effect.void }),
      EventStore.layerFromOrchestrationEventStore.pipe(
        Layer.provide(OrchestrationEventStore.layer),
        Layer.provide(layerDatabase),
      ),
      ProjectionStore.layer.pipe(
        Layer.provide(NodeCrypto.layerDigest),
        Layer.provide(layerDatabase),
      ),
      ProviderReplayHarness.layerWithRegistry(
        { name: "report-to-notices" },
        ProviderAdapterRegistry.layerFromAdapters([
          {
            instanceId,
            driver: ProviderDriverKind.make("codex"),
            getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
            planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
            openSession: () => Effect.die("reportTo tests must not open a provider process"),
          } as ProviderAdapter.ProviderAdapter["Service"],
        ]),
        { databaseLayer: layerDatabase, runEffectWorker: false },
      ),
    ),
  ),
  Layer.provideMerge(layerDatabase),
);

const ownerId = ThreadId.make("thread:owner");
const childId = ThreadId.make("thread:child");

const setup = (reportTo: ThreadReportTo) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    for (const [threadId, title, extra] of [
      [ownerId, "Owner", {}],
      [childId, "Long-lived worker", { reportTo }],
    ] as const) {
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`create:${threadId}`),
        projectId: ProjectId.make("project:report-to"),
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

const send = (threadId: ThreadId, id: string, inboxOnly?: true) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (orchestrator) =>
    orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`dispatch:${id}`),
      messageId: MessageId.make(id),
      threadId,
      text: `Work ${id}`,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: inboxOnly ? "agent" : "user",
      creationSource: inboxOnly ? "server" : "web",
      inboxOnly,
    }),
  );

/** Ends `run` as the provider would, and returns the event the reactor sees. */
const endRun = (
  run: OrchestrationV2Run,
  status: "completed" | "failed" | "interrupted" | "cancelled",
  started = true,
) =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const event = {
      id: EventId.make(`event:${run.id}:${status}`),
      type: "run.updated",
      threadId: run.threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status, startedAt: started ? now : null, completedAt: now },
    } satisfies OrchestrationV2DomainEvent;
    yield* sink.write({ events: [event] });
    return event;
  });

const persistCodexHold = (run: OrchestrationV2Run) =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const token = EventId.make("event:codex-admission-hold");
    const event = {
      type: "run.updated",
      id: token,
      threadId: run.threadId,
      runId: run.id,
      occurredAt: yield* DateTime.now,
      payload: {
        ...run,
        status: "starting",
        codexUsageHold: { token, reason: "paused", resetAt: null },
      },
    } satisfies OrchestrationV2DomainEvent;
    yield* sink.write({ events: [event] });
    return event;
  });

const ownerNotices = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const { messages } = yield* orchestrator.getThreadProjection(ownerId);
  return messages.filter((message) => message.notification?.source.kind === "reporting_thread");
});

const childRuns = Effect.flatMap(Orchestrator.OrchestratorV2, (orchestrator) =>
  orchestrator.getThreadProjection(childId).pipe(Effect.map((projection) => projection.runs)),
);

it.effect.each(["thread.settle", "thread.auto-settle"] as const)(
  "keeps a default turn report and a later %s in the owner's inbox without a wake",
  (type) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const engine = yield* Orchestrator.OrchestratorV2;
      yield* setup({ threadId: ownerId });
      yield* engine.dispatch({
        type: "thread.settle",
        commandId: CommandId.make("settle:owner"),
        threadId: ownerId,
      });
      yield* send(childId, "reported-work");
      const [run] = yield* childRuns;
      const ended = yield* endRun(run!, "completed");
      yield* notices.handle(ended);
      yield* notices.handle(ended);
      yield* engine.dispatch({
        type: "thread.settle",
        commandId: CommandId.make("settle:owner-with-inbox"),
        threadId: ownerId,
      });
      const before = yield* engine.getThreadProjection(ownerId);
      expect(before.thread.settledAt).not.toBeNull();
      expect(before.runs).toHaveLength(1);
      expect(before.runs[0]).toMatchObject({ inboxOnly: true, status: "queued", startedAt: null });
      const passiveReport = (yield* ownerNotices)[0];
      expect(passiveReport?.text).toContain("finished a turn");
      expect(passiveReport?.text).toContain("Prompt: Work reported-work");

      yield* TestClock.adjust(1);
      const oldActivity = DateTime.makeUnsafe(-1000);
      const receipt = yield* engine.dispatch({
        commandId: CommandId.make("settle:reporter"),
        threadId: childId,
        ...(type === "thread.auto-settle"
          ? { type, snapshotAt: yield* DateTime.now, settledAt: oldActivity }
          : { type }),
      });
      const event = receipt.storedEvents.find(
        ({ event }) => event.type === "thread.settled",
      )?.event;
      expect(event).toBeDefined();
      if (type === "thread.settle") yield* notices.handle(event!);
      yield* notices.recover();
      yield* notices.handle(event!);
      const reports = yield* ownerNotices;
      expect(reports).toHaveLength(2);
      expect(reports[1]?.text).toContain("settled.");
      const after = yield* engine.getThreadProjection(ownerId);
      expect(after.thread.settledAt).toEqual(before.thread.settledAt);
      expect(after.runs).toHaveLength(2);
      expect(
        after.runs.find((candidate) => candidate.userMessageId === reports[1]?.id),
      ).toMatchObject({ inboxOnly: true, status: "queued", startedAt: null });
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["failed", "interrupted"] as const)(
  "wakes an idle owner immediately when a default reporter's turn is %s",
  (status) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const engine = yield* Orchestrator.OrchestratorV2;
      yield* setup({ threadId: ownerId });
      yield* send(childId, "urgent-report");
      const [run] = yield* childRuns;
      yield* notices.handle(yield* endRun(run!, status, status !== "interrupted"));
      const owner = yield* engine.getThreadProjection(ownerId);
      expect(owner.runs).toHaveLength(1);
      expect(owner.runs[0]).toMatchObject({ status: "starting" });
      expect(owner.runs[0]?.inboxOnly).toBeUndefined();
    }).pipe(Effect.provide(layerTest)),
);

const testClient = McpSchema.McpServerClient.of({
  clientId: 1,
  clientCapabilities: {},
  clientInfo: { name: "report-to-test", version: "1" },
  protocolVersion: "2025-06-18",
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "report-to-test", version: "1" },
  },
  getClient: Effect.die("unused"),
});

const PeerReportToolkit = Toolkit.make(PeerReportToTool, PeerReportersTool, PeerSubscriptionTool);
const layerPeerReportMcp = McpHttpServer.toolkitRegistration(
  PeerReportToolkit,
  McpToolAccess.toLayer(PeerReportToolkit, {
    t3_peer_report_to: peerReportTo,
    t3_peer_reporters: peerReporters,
    t3_peer_subscription: peerSubscription,
  }),
).pipe(Layer.provideMerge(McpHttpServer.layerInProcessMcpServer));

const decodePeerResult = <S extends Schema.Decoder<unknown>>(schema: S, result: unknown) =>
  Schema.decodeUnknownEffect(schema)(result).pipe(Effect.orDie);

it.live.each(["turn", DEFAULT_THREAD_REPORT_ON, "never", "hold-mode-change"] as const)(
  "delivers a linked %s report once after an outage and a lost reply",
  (mode) =>
    Effect.gen(function* () {
      const sourceId = EnvironmentId.make("reporter-environment");
      const destinationId = EnvironmentId.make("owner-environment");
      // Identical thread IDs on each host must still address the owner by environment.
      yield* setup({
        threadId: ownerId,
        environmentId: destinationId,
        ...(mode === DEFAULT_THREAD_REPORT_ON
          ? {}
          : { on: mode === "hold-mode-change" ? "turn" : mode }),
      });
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const engine = yield* Orchestrator.OrchestratorV2;
      const registrations = yield* Layer.build(
        layerPeerReportMcp.pipe(
          Layer.provide(
            Layer.mock(ThreadManagementService)({
              getThreadShell: engine.getThreadShell,
              getThreadRecords: engine.getThreadRecords,
              getReportingThreads: engine.getReportingThreads,
              dispatch: engine.dispatch,
            }),
          ),
        ),
      );
      const server = Context.get(registrations, McpServer.McpServer);
      const sendReceipt = yield* Deferred.make<void>();
      let calls = 0;
      const mockPeer = PeerMcpClient.of({
        call: (input) =>
          Effect.gen(function* () {
            if (++calls === 1)
              return yield* PeerTransportFailure.from({
                kind: "unreachable",
                label: "Peer",
                urls: [],
              });
            expect(input.environmentId).toBe(destinationId);
            const result = yield* server
              .callTool({ name: input.tool, arguments: input.arguments })
              .pipe(
                Effect.provideService(McpSchema.McpServerClient, testClient),
                Effect.provideService(McpInvocationContext, {
                  environmentId: destinationId,
                  capabilities: new Set(["orchestration"] as const),
                  issuedAt: 0,
                  requestNamespace: "peer-test",
                  thread: undefined,
                  client: {
                    sessionId: "peer-test",
                    label: "Reporter",
                    access: "full-access",
                    linked: true,
                    senderThread: input.sender,
                    narrowedTo: input.limits,
                  },
                }),
                Effect.orDie,
              );
            expect(result.isError).toBeFalsy();
            if (calls === 2) return yield* PeerTransportFailure.from({ kind: "replyLost" });
            yield* Deferred.succeed(sendReceipt, undefined);
            return yield* decodePeerResult(input.success, result.structuredContent);
          }),
      });
      const remote = Context.get(
        yield* Layer.build(
          RemoteReport.layer.pipe(
            Layer.provide(Layer.succeed(PeerMcpClient, mockPeer)),
            Layer.provide(
              Layer.mock(PeerLinks)({
                get: () =>
                  Effect.succeedSome({
                    environmentId: destinationId,
                    label: "Owner",
                    urls: [],
                    access: "full-access",
                    linkedAt: DateTime.makeUnsafe(0),
                    expiresAt: DateTime.makeUnsafe(3600000),
                    lastReachedAt: null,
                    lastError: null,
                  }),
              }),
            ),
            Layer.provide(
              Layer.succeed(ServerEnvironmentIdentity, {
                getEnvironmentId: Effect.succeed(sourceId),
              }),
            ),
          ),
        ),
        RemoteReport.RemoteReportToDelivery,
      );
      const notices = Context.get(
        yield* Layer.build(
          Layer.fresh(ReportToNotices.layer).pipe(
            Layer.provide(layerDatabase),
            Layer.provide(Layer.succeed(RemoteReport.RemoteReportToDelivery, remote)),
          ),
        ),
        ReportToNotices.ReportToNotices,
      );
      if (mode === "turn") {
        yield* updateThread(childId, {}).pipe(
          Effect.provideService(Registration, {
            entry: {
              environmentId: destinationId,
              threadId: ownerId,
              boundAt: "1970-01-01T00:00:00.000Z",
              runtimeMode: "full-access",
              interactionMode: "default",
            },
            remove: false,
          }),
        );
      }
      yield* send(childId, "remote-work");
      const [run] = yield* childRuns;
      const held =
        mode === "never" || mode === "hold-mode-change" ? yield* persistCodexHold(run!) : undefined;
      if (held !== undefined) yield* send(ownerId, "busy-linked-owner");
      yield* notices.handle(held ?? (yield* endRun(run!, "completed")));
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const reporter = yield* projections.findThread(childId);
      expect(reporter?.reportTo?.environmentId).toBe(destinationId);
      if (mode === "turn") {
        expect(reporter?.linkedSubscribers).toHaveLength(1);
        const duplicate =
          EffectOutbox.peerReportEffectPrefix(reporter!.reportTo!, "send") +
          subscriptionNoticeId(ownerId, childId, run!.id);
        expect(yield* outbox.get(duplicate)).toEqual(Option.none());
      }
      expect(yield* projections.getReportingThreads(ownerId)).toHaveLength(0);
      expect(
        (yield* projections.getReportingThreads(ownerId, destinationId)).map(({ id }) => id),
      ).toEqual([childId]);

      // The same dedicated worker processes jobs already persisted before it starts.
      const messageId =
        held === undefined
          ? ReportToNotices.finishedReportToNoticeMessageId(childId, run!.id)
          : MessageId.make(
              reportToHoldNoticePrefix(childId) +
                codexHoldKey(run!.id, held.payload.codexUsageHold),
            );
      const effectId =
        EffectOutbox.peerReportEffectPrefix(reporter!.reportTo!, "send", held !== undefined) +
        messageId;
      expect(Option.getOrThrow(yield* outbox.get(effectId)).status).toBe("pending");
      if (held === undefined) {
        yield* updateThread(childId, {
          reportTo: {
            threadId: ownerId,
            environmentId: destinationId,
            on: mode === "turn" ? "turn" : DEFAULT_THREAD_REPORT_ON,
          },
        });
        expect((yield* engine.getThreadShell(childId))?.reportTo?.boundAt).toBe(
          reporter!.reportTo!.boundAt,
        );
      }
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* remote.start();
          yield* Deferred.await(sendReceipt).pipe(
            Effect.timeout("5 seconds"),
            Effect.catch(() =>
              outbox.get(effectId).pipe(
                Effect.flatMap((job) => {
                  const lastError = Option.getOrUndefined(job)?.lastError;
                  return Effect.die(
                    new Error(
                      `After ${calls} peer calls the report has no receipt. ${lastError ?? "No recorded dispatch error."}`,
                    ),
                  );
                }),
              ),
            ),
          );
          yield* outbox.awaitSettled(effectId).pipe(Effect.timeout("5 seconds"));
          expect(Option.getOrThrow(yield* outbox.get(effectId)).status).toBe("succeeded");
          expect(calls).toBe(3);
          const delivered = yield* ownerNotices;
          expect(delivered).toHaveLength(1);
          const { runs: receivingRuns } = yield* engine.getThreadProjection(ownerId);
          const receiving = receivingRuns.find((run) => run.userMessageId === delivered[0]?.id);
          expect(receiving?.status).toBe(mode === "turn" ? "starting" : "queued");
          expect(receiving?.inboxOnly).toBe(mode === DEFAULT_THREAD_REPORT_ON ? true : undefined);
          expect(delivered[0]?.linkedSender).toMatchObject({
            environmentId: sourceId,
            threadId: childId,
          });
          expect(delivered[0]?.text).toContain("Reporting thread [Long-lived worker]");
          if (held !== undefined) {
            if (mode === "hold-mode-change") {
              yield* engine.dispatch({
                type: "thread.metadata.update",
                commandId: CommandId.make("change-linked-reporting-mode"),
                threadId: childId,
                reportTo: { threadId: ownerId, environmentId: destinationId, on: "never" },
              });
            }
            // Stop can preserve the token in the terminal event.
            const released = yield* endRun(held.payload, "interrupted", false);
            // After a restart the terminal transition may only be visible in the projection.
            if (mode === "hold-mode-change") yield* notices.recover();
            else yield* notices.handle(released);
            const cancelId =
              EffectOutbox.peerReportEffectPrefix(reporter!.reportTo!, "cancel", true) + messageId;
            yield* outbox.awaitSettled(cancelId).pipe(Effect.timeout("5 seconds"));
            const after = yield* engine.getThreadProjection(ownerId);
            expect(after.runs.find((run) => run.id === receiving?.id)?.status).toBe("cancelled");
          }
        }),
      );
    }).pipe(Effect.provide(Layer.merge(layerTest, NodeCrypto.layerDigest))),
);

it.effect("keeps a lineage-only relationship without reporting live or on recovery", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    yield* setup({ threadId: ownerId, on: "never" });
    yield* send(childId, "lineage-only");
    const [run] = yield* childRuns;
    yield* notices.handle(yield* endRun(run!, "completed"));
    yield* notices.recover();
    expect(yield* ownerNotices).toEqual([]);
    const [reporter] = yield* projections.getReportingThreads(ownerId);
    expect(reporter?.reportTo).toMatchObject({ threadId: ownerId, on: "never" });
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["turn", "settle"] as const)(
  "does not report a cancellation after startup in %s mode",
  (on) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      yield* setup({ threadId: ownerId, on, boundAt: DateTime.formatIso(yield* DateTime.now) });
      yield* send(childId, "cancel-after-startup");
      const [run] = yield* childRuns;
      yield* notices.handle(yield* endRun(run!, "cancelled"));
      expect(yield* ownerNotices).toEqual([]);
      yield* notices.recover();
      expect(yield* ownerNotices).toEqual([]);
    }).pipe(Effect.provide(layerTest)),
);

/** The compaction T3 starts at the end of `work`'s turn. */
const compactAfter = Effect.fnUntraced(function* (work: OrchestrationV2Run) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const messageId = MessageId.make(`idle-compact:turn-end:${work.id}`);
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("dispatch:turn-end"),
    messageId,
    threadId: childId,
    text: "/compact",
    attachments: [],
    idleCompaction: "onReturn",
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  });
  return (yield* childRuns).find((run) => run.userMessageId === messageId)!;
});

const answerIn = Effect.fnUntraced(function* (run: OrchestrationV2Run, text: string) {
  const now = yield* DateTime.now;
  yield* (yield* EventSink.EventSinkV2).write({
    events: [
      {
        id: EventId.make(`answer:${run.id}`),
        type: "message.updated",
        threadId: run.threadId,
        runId: run.id,
        occurredAt: now,
        payload: {
          id: MessageId.make(`answer:${run.id}`),
          threadId: run.threadId,
          runId: run.id,
          nodeId: run.rootNodeId,
          role: "assistant",
          text,
          attachments: [],
          streaming: false,
          createdBy: "agent",
          creationSource: "provider",
          createdAt: now,
          updatedAt: now,
        },
      },
    ],
  });
});

it.effect.each([
  ["turn", "completed"],
  ["settle", "completed"],
  ["turn", "failed"],
  ["settle", "failed"],
] as const)(
  "reports a turn that T3 compacts after, and not the compaction, in %s mode (%s)",
  ([on, outcome]) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      yield* setup({ threadId: ownerId, on });
      yield* send(childId, "work");
      const [work] = yield* childRuns;
      const ended = yield* endRun(work!, "completed");
      const compaction = yield* compactAfter(work!);
      // The compaction already runs when the reaction to the turn's end reads the thread.
      yield* notices.handle(ended);
      const reports = yield* ownerNotices;
      expect(reports).toHaveLength(1);
      expect(reports[0]?.text).toContain(
        on === "settle"
          ? "finished a turn with no more work ready to run."
          : "which reports to you, finished a turn.]",
      );

      yield* notices.handle(yield* endRun(compaction, outcome));
      yield* notices.recover();
      expect(yield* ownerNotices).toHaveLength(1);
    }).pipe(Effect.provide(layerTest)),
);

// Claude can read a finished background task's notification while it compacts, and answers it there.
it.effect.each(["live", "recovery"] as const)(
  "reports what an agent answered during T3's compaction (%s)",
  (path) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      yield* setup({ threadId: ownerId, on: "settle" });
      yield* send(childId, "work");
      const [work] = yield* childRuns;
      yield* notices.handle(yield* endRun(work!, "completed"));
      const compaction = yield* compactAfter(work!);
      yield* answerIn(compaction, "The build finished: all green.");
      const ended = yield* endRun(compaction, "completed");
      yield* path === "live" ? notices.handle(ended) : notices.recover();
      const reports = yield* ownerNotices;
      expect(reports).toHaveLength(2);
      expect(reports[1]?.text).toContain("The build finished: all green.");
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["live", "recovery"] as const)(
  "keeps one FYI when a queued follow-up is cancelled (%s)",
  (path) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const sink = yield* EventSink.EventSinkV2;
      yield* setup({ threadId: ownerId });
      yield* send(childId, "completed-before-cancellation");
      yield* send(childId, "cancel-before-start");
      const [first, second] = yield* childRuns;
      yield* notices.handle(yield* endRun(first!, "completed"));
      expect(yield* ownerNotices).toHaveLength(1);
      const now = yield* DateTime.now;
      const cancelled = {
        id: EventId.make("cancelled:report-follow-up"),
        type: "run.updated",
        threadId: childId,
        runId: second!.id,
        occurredAt: now,
        payload: { ...second!, status: "cancelled", queuePosition: null, completedAt: now },
      } satisfies OrchestrationV2DomainEvent;
      expect(second!.status).toBe("queued");
      yield* sink.write({ events: [cancelled] });
      if (path === "live") yield* notices.handle(cancelled);
      else yield* notices.recover();
      expect(yield* ownerNotices).toHaveLength(1);
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["live", "recovery"] as const)(
  "wakes on queue drain in settle mode after a queued follow-up is cancelled (%s)",
  (path) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const sink = yield* EventSink.EventSinkV2;
      yield* setup({ threadId: ownerId, on: "settle" });
      yield* send(childId, "completed-before-cancellation");
      yield* send(childId, "cancel-before-start");
      yield* send(childId, "passive-fyi", true);
      const [first, second, pendingFyi] = yield* childRuns;
      expect(pendingFyi).toMatchObject({ status: "queued", inboxOnly: true });
      // The raw cancel below bypasses the thread lock, so let the engine's queued start for
      // `second` land first; otherwise that start can overwrite the cancellation.
      const secondLeftQueue = yield* (yield* Orchestrator.OrchestratorV2).streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === second!.id &&
            event.payload.status !== "queued",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* notices.handle(yield* endRun(first!, "completed"));
      yield* Fiber.join(secondLeftQueue);
      expect(yield* ownerNotices).toHaveLength(0);
      const now = yield* DateTime.now;
      const cancelled = {
        id: EventId.make("cancelled:report-follow-up"),
        type: "run.updated",
        threadId: childId,
        runId: second!.id,
        occurredAt: now,
        payload: { ...second!, status: "cancelled", queuePosition: null, completedAt: now },
      } satisfies OrchestrationV2DomainEvent;
      expect(second!.status).toBe("queued");
      yield* sink.write({ events: [cancelled] });
      if (path === "live") yield* notices.handle(cancelled);
      else yield* notices.recover();
      const reports = yield* ownerNotices;
      expect(reports).toHaveLength(1);
      expect(reports[0]?.text).toContain("finished a turn with no more work ready to run.");
      const engine = yield* Orchestrator.OrchestratorV2;
      const owner = yield* engine.getThreadProjection(ownerId);
      expect(owner.runs[0]?.inboxOnly).toBeUndefined();
      expect(owner.runs[0]?.status).toBe("starting");
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["turn", DEFAULT_THREAD_REPORT_ON] as const)(
  "recovers all missed %s reports since the current binding",
  (mode) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const engine = yield* Orchestrator.OrchestratorV2;
      yield* setup({ threadId: ownerId, on: "settle" });
      yield* send(childId, "previous-binding");
      const [previous] = yield* childRuns;
      yield* endRun(previous!, "completed");
      yield* TestClock.adjust("1 second");
      yield* engine.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("bind:per-turn"),
        threadId: childId,
        reportTo: { threadId: ownerId, ...(mode === "turn" ? { on: mode } : {}) },
      });
      for (const id of ["already-delivered", "first-missed", "second-missed"]) {
        yield* send(childId, id);
        const run = (yield* childRuns).find((candidate) => candidate.userMessageId === id)!;
        const ended = yield* endRun(run, "completed");
        if (id === "already-delivered") yield* notices.handle(ended);
      }
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const reporter = yield* engine.getThreadShell(childId);
      const pending = yield* store.getPendingReportToRuns({
        reporterId: childId,
        ownerId,
        boundAt: reporter!.reportTo!.boundAt!,
        messagePrefix: `message:report-to:${encodeURIComponent(childId)}:`,
        issuePrefix: REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX,
        afterOrdinal: 0,
      });
      expect(pending.map((run) => run.userMessageId)).toEqual(["first-missed", "second-missed"]);
      yield* notices.recover();
      yield* notices.recover();
      expect(yield* ownerNotices).toHaveLength(3);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("does not replay the history of a legacy implicit reporting relationship", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    const engine = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    yield* setup({ threadId: ownerId });
    for (const key of ["old-first", "old-last"]) {
      yield* send(childId, key);
      const run = (yield* childRuns).at(-1)!;
      yield* endRun(run, "completed");
    }
    yield* engine.dispatch({
      type: "thread.settle",
      commandId: CommandId.make("settle:old-reporter"),
      threadId: childId,
    });
    const { thread } = yield* engine.getThreadProjection(childId);
    const { on, ...legacyReportTo } = thread.reportTo!;
    expect(on).toBe(DEFAULT_THREAD_REPORT_ON);
    yield* sink.write({
      events: [
        {
          type: "thread.metadata-updated",
          id: EventId.make("event:legacy-report-to"),
          threadId: childId,
          occurredAt: yield* DateTime.now,
          payload: { ...thread, reportTo: legacyReportTo },
        },
      ],
    });
    yield* notices.recover();
    const { runs } = yield* engine.getThreadProjection(ownerId);
    expect(runs).toHaveLength(1);
    expect(runs[0]).toMatchObject({ inboxOnly: true, status: "queued" });
  }).pipe(Effect.provide(layerTest)),
);

it.effect("continues recovering later notices after one dispatch fails", () =>
  Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    let firstReport = true;
    const context = yield* Layer.build(
      Layer.fresh(ReportToNotices.layer).pipe(Layer.provide(layerDatabase)),
    ).pipe(
      Effect.provideService(Orchestrator.OrchestratorV2, {
        ...engine,
        dispatch: (command) => {
          if (
            command.type === "message.dispatch" &&
            command.notification?.source.kind === "reporting_thread" &&
            firstReport
          ) {
            firstReport = false;
            return Effect.fail(
              new Orchestrator.OrchestratorDispatchError({
                commandId: command.commandId,
                commandType: command.type,
                cause: "Injected failure",
              }),
            );
          }
          return engine.dispatch(command);
        },
      }),
    );
    const notices = Context.get(context, ReportToNotices.ReportToNotices);
    yield* setup({ threadId: ownerId, on: "turn" });
    for (const id of ["fail-this-report", "deliver-next-report"]) {
      yield* send(childId, id);
      const run = (yield* childRuns).find((candidate) => candidate.userMessageId === id)!;
      yield* endRun(run, "completed");
    }
    yield* notices.recover();
    expect(yield* ownerNotices).toHaveLength(1);
    const { turnItems } = yield* engine.getThreadProjection(childId);
    expect(turnItems.filter((item) => item.title === "Report delivery issue")).toHaveLength(1);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("records uncertainty only for a receiving run abandoned by restart", () =>
  Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    const notices = yield* ReportToNotices.ReportToNotices;
    yield* setup({ threadId: ownerId, on: "turn" });
    yield* send(childId, "report-near-restart");
    const [first] = yield* childRuns;
    yield* notices.handle(yield* endRun(first!, "completed"));
    yield* send(childId, "report-owner-cancels");
    const [, second] = yield* childRuns;
    yield* notices.handle(yield* endRun(second!, "completed"));
    const [, manual] = yield* ownerNotices;
    const owner = yield* engine.getThreadProjection(ownerId);
    const queued = owner.runs.find((run) => run.userMessageId === manual?.id)!;
    expect(queued.status).toBe("queued");
    yield* engine.dispatch({
      type: "queued-run.cancel",
      commandId: CommandId.make("manual-report-cancel"),
      threadId: ownerId,
      runId: queued.id,
    });
    yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService.use((service) =>
      service.reconcile("startup"),
    ).pipe(Effect.provide(layerRecovery));
    const { turnItems } = yield* engine.getThreadProjection(childId);
    const failures = turnItems.filter((item) => item.title === "Report delivery issue");
    expect(failures).toMatchObject([
      { message: expect.stringContaining("The report may not have been delivered.") },
    ]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("abandons a promoted report steer on restart without resending it", () =>
  Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    const notices = yield* ReportToNotices.ReportToNotices;
    const sink = yield* EventSink.EventSinkV2;
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    yield* setup({ threadId: ownerId, on: "turn" });
    yield* send(ownerId, "owner-primary");
    yield* send(childId, "report-to-promote");
    const [childRun] = yield* childRuns;
    yield* notices.handle(yield* endRun(childRun!, "completed"));
    const [report] = yield* ownerNotices;
    const owner = yield* engine.getThreadProjection(ownerId);
    const run = owner.runs.find((entry) => entry.userMessageId === "owner-primary")!;
    const queued = owner.runs.find((entry) => entry.userMessageId === report!.id)!;
    const primary = owner.turnItems.find(
      (item) => item.type === "user_message" && item.runId === run.id,
    );
    if (primary?.type !== "user_message") throw new Error("Missing primary user message.");
    expect(queued.status).toBe("queued");
    const now = yield* DateTime.now;
    const providerTurnId = ProviderTurnId.make("provider-turn:report-steer");
    const itemId = IdAllocator.derive.userTurnItem({ messageId: report!.id });
    const commandId = CommandId.make("command:promoted-report-steer");
    const effectId = "effect:promoted-report-steer";
    yield* sink.writeWithEffects({
      events: [
        {
          id: EventId.make("event:promoted-report-queue"),
          type: "run.updated",
          threadId: ownerId,
          runId: queued.id,
          occurredAt: now,
          payload: { ...queued, status: "cancelled", queuePosition: null, completedAt: now },
        },
        {
          id: EventId.make("event:promoted-report-message"),
          type: "message.updated",
          threadId: ownerId,
          runId: run.id,
          occurredAt: now,
          payload: { ...report!, runId: run.id, nodeId: primary.nodeId, updatedAt: now },
        },
        {
          id: EventId.make("event:promoted-report-item"),
          type: "turn-item.updated",
          threadId: ownerId,
          runId: run.id,
          occurredAt: now,
          payload: notificationTurnItem(
            {
              ...primary,
              id: itemId,
              providerTurnId,
              messageId: report!.id,
              text: report!.text,
              inputIntent: "promoted_queued_to_steer",
              status: "completed",
              completedAt: now,
            },
            report!,
            [],
          ),
        },
      ],
      effects: [
        {
          id: effectId,
          commandId,
          threadId: ownerId,
          request: {
            type: "provider-turn.steer",
            providerSessionId: ProviderSessionId.make("session:report-steer"),
            providerThreadId: run.providerThreadId!,
            providerTurnId,
            messageId: report!.id,
          },
        },
      ],
    });
    expect(Option.getOrThrow(yield* outbox.get(effectId)).status).toBe("pending");
    yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService.use((service) =>
      service.reconcile("startup"),
    ).pipe(Effect.provide(layerRecovery));
    yield* engine.recoverUnreadSteers;
    yield* notices.recover();
    const { turnItems } = yield* engine.getThreadProjection(childId);
    expect(turnItems.filter((item) => item.title === "Report delivery issue")).toHaveLength(1);
    expect(Option.getOrThrow(yield* outbox.get(effectId)).status).toBe("cancelled");
    expect(
      (yield* engine.getThreadProjection(ownerId)).turnItems.find((item) => item.id === itemId),
    ).toMatchObject({ type: "notification", status: "completed" });
    expect(yield* ownerNotices).toHaveLength(1);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("stores one failure if two paths prepare the same reporter notice", () =>
  Effect.gen(function* () {
    yield* setup({ threadId: ownerId });
    const sink = yield* EventSink.EventSinkV2;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const make = reportToDeliveryFailureEvent(store, {
      reporterId: childId,
      ownerId,
      messageId: MessageId.make("report-race"),
      reason: "Delivery could not be confirmed.",
    });
    const [first, second] = yield* Effect.all([make, make]);
    expect(first?.id).toBe(second?.id);
    yield* Effect.all([sink.write({ events: [first!] }), sink.write({ events: [second!] })], {
      concurrency: "unbounded",
    });
    const engine = yield* Orchestrator.OrchestratorV2;
    const { turnItems } = yield* engine.getThreadProjection(childId);
    expect(turnItems.filter((item) => item.title === "Report delivery issue")).toHaveLength(1);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("with on: turn, tells the owner after every turn, and failures at once", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    yield* setup({ threadId: ownerId, on: "turn" });
    yield* send(childId, "first");
    yield* send(childId, "second");
    const [first] = yield* childRuns;
    yield* notices.handle(yield* endRun(first!, "completed"));
    const second = (yield* childRuns).find((run) => run.id !== first!.id)!;
    yield* notices.handle(yield* endRun(second, "failed"));
    const sent = yield* ownerNotices;
    expect(sent.map((message) => message.notification?.outcome)).toEqual(["completed", "failed"]);
    expect(sent[0]!.text).toContain("finished a turn and has more queued");
    expect(sent[1]!.text).toContain("failed its turn");
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["live", "recovery"] as const)(
  "a router worker 503 arms default recovery at reset and tells the owner it will resume (%s)",
  (delivery) =>
    Effect.gen(function* () {
      yield* setup({ threadId: ownerId, on: "never" });
      yield* send(childId, "Continue");
      const [run] = yield* childRuns;
      const notices = yield* ReportToNotices.ReportToNotices;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      const resetAt = DateTime.formatIso(DateTime.add(now, { minutes: 5 }));
      yield* sink.write({
        events: [
          {
            type: "turn-item.updated",
            id: EventId.make("event:router-work-quota-pause"),
            threadId: childId,
            runId: run!.id,
            occurredAt: now,
            payload: {
              id: TurnItemId.make("item:router-work-quota-pause"),
              type: "error",
              threadId: childId,
              runId: run!.id,
              nodeId: run!.rootNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "failed",
              title: "Usage limit reached",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              failure: {
                class: "usage_limit",
                code: ROUTER_WORK_QUOTA_PAUSE,
                message: "Quota admission deferred (5h).",
                resetAt,
                retryable: true,
              },
            },
          },
        ],
      });
      const ended = yield* endRun(run!, "failed");
      if (delivery === "live") yield* notices.handle(ended);
      else yield* notices.recover();
      yield* notices.recover();
      const candidate = (yield* store.getLimitRecoveryCandidates({
        now,
        autoResume: false,
        snooze: false,
      })).find(({ id }) => id === childId)!;
      const arm = limitRecoveryCommand(candidate, false, DateTime.toEpochMillis(now));
      expect(arm).toMatchObject({
        type: "thread.metadata.update",
        limitRecovery: { autoResume: true, resetAt },
      });
      if (arm?.type !== "thread.metadata.update" || arm.limitRecovery == null) return;
      const waiting = {
        ...candidate,
        limitRecovery: { ...arm.limitRecovery, autoResume: true, snooze: false },
      };
      expect(limitRecoveryCommand(waiting, false, Date.parse(resetAt) - 1)).toBeNull();
      expect(limitRecoveryCommand(waiting, false, Date.parse(resetAt))).toMatchObject({
        type: "message.dispatch",
        usageLimitContinuationOfRunId: run!.id,
      });
      const sent = yield* ownerNotices;
      expect(sent).toHaveLength(1);
      const [notice] = sent;
      expect(notice?.notification?.outcome).toBe("updated");
      expect(notice?.text).toContain(`hit a usage limit that resets at ${resetAt}`);
      expect(notice?.text).toContain(`{ threadId: "${childId}", action: "release" }`);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("reports a workspace preparation failure before the provider starts", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    yield* setup({ threadId: ownerId });
    yield* send(childId, "prepare-workspace");
    const [run] = yield* childRuns;
    yield* notices.handle(yield* endRun(run!, "failed", false));
    const sent = yield* ownerNotices;
    expect(sent).toHaveLength(1);
    expect(sent[0]!.notification?.outcome).toBe("failed");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("stops telling the owner once reportTo is cleared", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* setup({ threadId: ownerId });
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("clear:report-to"),
      threadId: childId,
      reportTo: null,
    });
    yield* send(childId, "only");
    const [run] = yield* childRuns;
    yield* notices.handle(yield* endRun(run!, "completed"));
    expect(yield* ownerNotices).toEqual([]);
    const { thread, turnItems } = yield* orchestrator.getThreadProjection(childId);
    expect(thread.reportTo).toBeNull();
    expect(thread.reportToClearedAt).toBeDefined();
    expect(turnItems).toContainEqual(
      expect.objectContaining({
        type: "system_notice",
        title: "Reporting thread changed",
        message: "This thread no longer has a reporting thread.",
      }),
    );
  }).pipe(Effect.provide(layerTest)),
);

it.effect("refuses a thread that reports to itself", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* setup({ threadId: ownerId });
    const refused = yield* orchestrator
      .dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("self:report-to"),
        threadId: childId,
        reportTo: { threadId: childId },
      })
      .pipe(Effect.flip);
    expect(String(refused.cause ?? refused)).toContain("cannot report to itself");
  }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "tells a busy owner about a question at once and drops the notice once it is answered",
  () =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      yield* setup({ threadId: ownerId });
      // The owner is busy, so the notice waits in its queue.
      yield* send(ownerId, "owner-work");
      const now = yield* DateTime.now;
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
      const event = (payload: OrchestrationV2RuntimeRequest) =>
        ({
          id: EventId.make(`event:${payload.status}`),
          type: "runtime-request.updated",
          threadId: childId,
          occurredAt: now,
          payload,
        }) satisfies OrchestrationV2DomainEvent;
      yield* notices.handle(event(request));
      const [notice] = yield* ownerNotices;
      expect(notice!.text).toContain("t3_pending_request");
      expect(
        (yield* orchestrator.getThreadProjection(ownerId)).runs.find(
          (run) => run.userMessageId === notice!.id,
        )?.inboxOnly,
      ).toBeUndefined();
      const queued = () =>
        orchestrator
          .getThreadProjection(ownerId)
          .pipe(
            Effect.map(({ runs }) => runs.find((run) => run.userMessageId === notice!.id)?.status),
          );
      expect(yield* queued()).toBe("queued");

      yield* notices.handle(event({ ...request, status: "resolved", resolvedAt: now }));
      expect(yield* queued()).toBe("cancelled");
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["turn", "never"] as const)("notifies a %s owner of a reporter's usage hold", (on) =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    const engine = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    yield* setup({ threadId: ownerId, on });
    if (on === "never") yield* send(ownerId, "busy-with-reporting-off");
    yield* send(childId, "held-work");
    const [heldRun] = yield* childRuns;
    const now = yield* DateTime.now;
    const until = DateTime.formatIso(DateTime.add(now, { minutes: 10 }));
    const hold = {
      type: "turn-item.updated",
      id: EventId.make("event:hold"),
      threadId: childId,
      occurredAt: now,
      payload: {
        type: "system_notice",
        id: TurnItemId.make("item:hold"),
        threadId: childId,
        runId: heldRun!.id,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 0,
        status: "running",
        title: "Usage hold",
        message: "Waiting for the usage window to reset.",
        startedAt: now,
        completedAt: null,
        updatedAt: now,
        keepWarm: { kind: "pin", resetAt: until, releaseAt: until },
      },
    } satisfies OrchestrationV2DomainEvent;
    yield* sink.write({ events: [hold] });
    yield* notices.handle(hold);
    const [notice] = yield* ownerNotices;
    expect(notice?.text).toContain("is held");
    const { runs } = yield* engine.getThreadProjection(ownerId);
    const noticeRun = runs.find((run) => run.userMessageId === notice?.id);
    expect(noticeRun?.inboxOnly).toBeUndefined();
    expect(noticeRun?.status).toBe(on === "never" ? "queued" : "starting");
    if (on === "never") {
      const ended = {
        ...hold,
        id: EventId.make("event:hold-released"),
        payload: { ...hold.payload, status: "completed", completedAt: now },
      } satisfies OrchestrationV2DomainEvent;
      yield* sink.write({ events: [ended] });
      yield* notices.handle(ended);
      // The next router poll may show the same wait again, so the drop waits out its grace.
      yield* TestClock.adjust("46 seconds");
      const released = yield* engine.getThreadProjection(ownerId);
      expect(released.runs.find((run) => run.id === noticeRun?.id)?.status).toBe("cancelled");
    }
  }).pipe(Effect.provide(layerTest)),
);

// Fork: a warm stall's notice once told an owner to move it, which rewrote its whole cache cold.
it.each([
  {
    name: "a warm reserve stall",
    hold: { protectedReserve: true, account: "a@example.com", resetAt: "2026-12-08T05:00:00.000Z" },
    state: "stalled",
    says: ["kept warm", "Do not move it", "2026-12-08T05:00:00.000Z", "usage reserve"],
  },
  {
    name: "a stall with a router reason this version does not know",
    hold: { routerReason: "new_rule", resetAt: "2026-12-08T05:00:00.000Z" },
    state: "stalled",
    says: ["The router's reason: new rule."],
  },
  {
    name: "a cold pin hold with no known reset",
    hold: {
      kind: "pin",
      resetUnknown: true,
      account: "a@example.com",
      resetAt: "2026-12-08T03:00:00.000Z",
    },
    state: "held",
    says: [
      "until the router can use account a@example.com again",
      "checks again at 2026-12-08T03:00:00.000Z",
      "then move it",
    ],
    omits: ["cold", "warm"],
  },
  {
    name: "a pin hold with a cold cache",
    hold: { kind: "pin", cache: "cold", resetAt: "2026-12-08T05:00:00.000Z" },
    state: "held",
    says: ["Its prompt cache is cold.", "then move it"],
  },
  {
    // Dec 24, 2026: two delegates on a used-up account were called cold with 40 minutes left.
    name: "a pin hold whose cache still lives",
    hold: {
      kind: "pin",
      cache: "warm",
      cacheExpiresAt: "2026-12-08T04:00:00.000Z",
      accountSpent: true,
      resetAt: "2026-12-08T05:00:00.000Z",
    },
    state: "held",
    says: ["still warm until 2026-12-08T04:00:00.000Z", "Do not move it"],
    omits: ["cold", "then move it"],
  },
] as const)("describes $name as $state", ({ hold, state, says, ...row }) => {
  const notice = ReportToNotices.keepWarmHoldNotice({
    releaseAt: "2026-12-08T03:00:00.000Z",
    ...hold,
  });
  expect(notice.state).toBe(state);
  for (const text of says) expect(notice.body).toContain(text);
  for (const text of "omits" in row ? row.omits : []) expect(notice.body).not.toContain(text);
  expect(notice.body).not.toContain("unknown");
  if (state === "stalled") expect(notice.body).not.toContain("then move it");
});

it.effect.each(["turn", "never"] as const)(
  "notifies an owner in %s mode about a persisted Codex hold",
  (on) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const engine = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      yield* setup({ threadId: ownerId, on });
      yield* send(ownerId, "owner-working");
      yield* send(childId, "held-codex-turn");
      const [run] = yield* childRuns;
      const held = yield* persistCodexHold(run!);
      // Startup recovers the persisted hold before it saw any live event.
      yield* notices.recover();
      yield* notices.handle(held);
      const received = yield* ownerNotices;
      expect(received).toHaveLength(1);
      expect(received[0]?.text).toContain("paused");

      const released = {
        ...held,
        id: EventId.make("event:codex-admission-released"),
        payload: { ...held.payload, status: "running", codexUsageHold: null },
      } satisfies OrchestrationV2DomainEvent;
      yield* sink.write({ events: [released] });
      yield* notices.handle(released);
      yield* notices.recover();
      const { runs } = yield* engine.getThreadProjection(ownerId);
      expect(runs.find((entry) => entry.userMessageId === received[0]?.id)?.status).toBe(
        "cancelled",
      );
    }).pipe(Effect.provide(layerTest)),
);

it.effect("rejects the second reciprocal reportTo edge under concurrent updates", () =>
  Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    yield* setup({ threadId: ownerId });
    yield* engine.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("clear:edge-before-race"),
      threadId: childId,
      reportTo: null,
    });
    const results = yield* Effect.forEach(
      [
        [ownerId, childId],
        [childId, ownerId],
      ] as const,
      ([threadId, recipient]) =>
        engine
          .dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("race:report-to:" + threadId),
            threadId,
            reportTo: { threadId: recipient },
          })
          .pipe(Effect.result),
      { concurrency: "unbounded" },
    );
    expect(results.map(({ _tag }) => _tag).sort()).toEqual(["Failure", "Success"]);
    const [owner, child] = yield* Effect.all([
      engine.getThreadShell(ownerId),
      engine.getThreadShell(childId),
    ]);
    expect([owner?.reportTo?.threadId, child?.reportTo?.threadId].filter(Boolean)).toHaveLength(1);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("delivers a lower-mode reporter's notices and sends to its higher-mode owner", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    const engine = yield* Orchestrator.OrchestratorV2;
    yield* setup({ threadId: ownerId });
    // A full-access coordinator launches an auto worker that reports to it.
    yield* engine.dispatch({
      type: "thread.runtime-mode.set",
      commandId: CommandId.make("restrict:reporter"),
      threadId: childId,
      runtimeMode: "auto",
    });
    yield* send(childId, "report-from-auto");
    const [run] = yield* childRuns;
    yield* notices.handle(yield* endRun(run!, "completed"));
    expect(yield* ownerNotices).toHaveLength(1);

    const reporterLimit = {
      runtimeMode: "auto",
      interactionMode: "default",
      parentMessageSender: childId,
    } as const;
    const explicit = (
      id: string,
      text: string,
      options: { compactFirst?: true; freshContext?: true } = {},
    ) =>
      engine
        .dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`dispatch:${id}`),
          messageId: MessageId.make(id),
          threadId: ownerId,
          senderThreadId: childId,
          text,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          ...options,
          createdBy: "agent",
          creationSource: "mcp",
        })
        .pipe(Effect.provideService(DispatchModeLimit, reporterLimit));
    yield* explicit("explicit-report", "Status update");
    const { messages, runs } = yield* engine.getThreadProjection(ownerId);
    expect(messages.some((message) => message.id === MessageId.make("explicit-report"))).toBe(true);
    expect(
      runs.find((run) => run.userMessageId === MessageId.make("explicit-report"))?.inboxOnly,
    ).toBeUndefined();
    // The saved owner grants reporting only: a slash command stays above the reporter's limit.
    const refused = yield* Effect.flip(explicit("explicit-slash", "/compact"));
    expect(refused._tag).toBe("OrchestratorThreadAboveModeLimitError");
    for (const options of [{ compactFirst: true }, { freshContext: true }] as const) {
      const denied = yield* Effect.flip(explicit("explicit-maintenance", "Status update", options));
      expect(denied._tag).toBe("OrchestratorThreadAboveModeLimitError");
    }
  }).pipe(Effect.provide(layerTest)),
);

it.effect("records a visible notice once when a report cannot reach an archived owner", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    const engine = yield* Orchestrator.OrchestratorV2;
    yield* setup({ threadId: ownerId });
    yield* engine.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("archive:report-owner"),
      threadId: ownerId,
    });
    yield* send(childId, "finish-after-owner-archive");
    const [run] = yield* childRuns;
    const finished = yield* endRun(run!, "completed");
    yield* notices.handle(finished);
    yield* notices.handle(finished);
    expect(yield* ownerNotices).toHaveLength(0);
    const { turnItems } = yield* engine.getThreadProjection(childId);
    const issues = turnItems.filter(
      (item) => item.type === "system_notice" && item.title === "Report delivery issue",
    );
    expect(issues).toMatchObject([
      { type: "system_notice", message: expect.stringContaining("The owner thread is archived.") },
    ]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each([
  ["thread.archive", "archived"],
  ["thread.delete", "deleted"],
] as const)("records a visible notice on %s with a report still queued", ([type, action]) =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    const engine = yield* Orchestrator.OrchestratorV2;
    yield* setup({ threadId: ownerId });
    yield* send(ownerId, "keep-owner-busy");
    yield* send(childId, "report-to-busy-owner");
    const [run] = yield* childRuns;
    yield* notices.handle(yield* endRun(run!, "completed"));
    const [report] = yield* ownerNotices;
    const owner = yield* engine.getThreadProjection(ownerId);
    expect(owner.runs.find((item) => item.userMessageId === report?.id)?.status).toBe("queued");
    yield* engine.dispatch({
      type,
      commandId: CommandId.make(`${type}:report-owner`),
      threadId: ownerId,
    });
    const { turnItems } = yield* engine.getThreadProjection(childId);
    expect(turnItems).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          type: "system_notice",
          title: "Report delivery issue",
          message: expect.stringContaining(`${action} before the report`),
        }),
      ]),
    );
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["delete", "startup-failure", "startup-interruption"] as const)(
  "records a visible notice when the receiving run ends before startup (%s)",
  (outcome) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const engine = yield* Orchestrator.OrchestratorV2;
      yield* setup({ threadId: ownerId, on: "turn" });
      yield* send(childId, "report-to-idle-owner");
      const [source] = yield* childRuns;
      const finished = yield* endRun(source!, "completed");
      yield* notices.handle(finished);
      const [report] = yield* ownerNotices;
      const owner = yield* engine.getThreadProjection(ownerId);
      const receiving = owner.runs.find((run) => run.userMessageId === report?.id)!;
      expect(receiving).toMatchObject({ status: "starting", startedAt: null });
      if (outcome === "delete") {
        yield* engine.dispatch({
          type: "thread.delete",
          commandId: CommandId.make("delete:starting-report-owner"),
          threadId: ownerId,
        });
      } else {
        yield* endRun(receiving, outcome === "startup-failure" ? "failed" : "interrupted", false);
      }
      yield* notices.recover();
      const { turnItems } = yield* engine.getThreadProjection(childId);
      expect(turnItems.filter((item) => item.title === "Report delivery issue")).toHaveLength(1);
      expect(yield* ownerNotices).toHaveLength(1);
    }).pipe(Effect.provide(layerTest)),
);

const reviewerId = ThreadId.make("thread:reviewer");
const auditorId = ThreadId.make("thread:auditor");

const createThread = (
  threadId: ThreadId,
  extra: {
    readonly reportTo?: ThreadReportTo;
    readonly runtimeMode?: "full-access" | "approval-required";
  } = {},
) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (engine) =>
    engine.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${threadId}`),
      projectId: ProjectId.make("project:report-to"),
      threadId,
      title: threadId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      ...extra,
    }),
  );

let metadataUpdates = 0;
const updateThread = (
  threadId: ThreadId,
  update: {
    readonly subscribeTo?: ReadonlyArray<ThreadSubscription>;
    readonly subscriptionDeliverWithinMinutes?: number | null;
    readonly reportTo?: ThreadReportTo | null;
  },
) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (engine) =>
    engine.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make(`update:${++metadataUpdates}`),
      threadId,
      ...update,
    }),
  );

/** Runs one turn of `threadId` to its end and returns the event the reactor sees. */
const finishTurn = (threadId: ThreadId, id: string) =>
  Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    yield* send(threadId, id);
    const { runs } = yield* engine.getThreadProjection(threadId);
    const event = yield* endRun(
      runs.find((run) => run.userMessageId === MessageId.make(id))!,
      "completed",
    );
    yield* TestClock.adjust(1);
    return event;
  });

const inboxOf = (threadId: ThreadId) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (engine) => engine.getThreadProjection(threadId));

it.effect("reports the turns of a subscribed thread once, from the subscription on", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      yield* setup({ threadId: ownerId, on: "never" });
      yield* createThread(reviewerId);
      yield* notices.start();
      yield* finishTurn(childId, "before");
      // A client cannot ask for earlier turns by choosing the start itself.
      const subscribeTo = [{ threadId: childId, boundAt: "1970-01-01T00:00:00.000Z" }];
      yield* updateThread(reviewerId, { subscribeTo, subscriptionDeliverWithinMinutes: 60 });
      const [subscription] = (yield* inboxOf(reviewerId)).thread.subscribeTo!;
      expect(Date.parse(subscription!.boundAt!)).toBeGreaterThan(0);
      yield* TestClock.adjust(1);

      const ended = yield* finishTurn(childId, "after");
      yield* notices.handle(ended);
      yield* notices.recover();
      const { messages, runs } = yield* inboxOf(reviewerId);
      expect(messages).toHaveLength(1);
      expect(messages[0]!.text).toContain("quiet review");
      expect(messages[0]!.text).toContain(ended.runId);
      expect(runs[0]).toMatchObject({ status: "queued", inboxOnly: true });
      expect(DateTime.toEpochMillis(runs[0]!.inboxFlushAt!)).toBe(
        DateTime.toEpochMillis(ended.occurredAt) + 60 * 60_000,
      );
      expect(yield* ownerNotices).toHaveLength(0);

      // Saving the list again keeps a source's start.
      yield* updateThread(reviewerId, { subscribeTo: [{ threadId: childId }] });
      expect((yield* inboxOf(reviewerId)).thread.subscribeTo).toEqual([subscription]);

      yield* updateThread(reviewerId, { subscribeTo: [] });
      yield* TestClock.adjust(1);
      yield* finishTurn(childId, "unsubscribed");
      expect((yield* inboxOf(reviewerId)).messages).toHaveLength(1);
    }),
  ).pipe(Effect.provide(layerTest)),
);

it.effect("sends an owner that also subscribes one report for a turn, also after it changes", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    yield* setup({ threadId: ownerId });
    yield* createThread(reviewerId);
    for (const threadId of [ownerId, reviewerId])
      yield* updateThread(threadId, { subscribeTo: [{ threadId: childId }] });
    yield* notices.handle(yield* finishTurn(childId, "shared"));
    expect(yield* ownerNotices).toHaveLength(1);
    expect((yield* ownerNotices)[0]!.text).toContain("which reports to you");
    expect((yield* inboxOf(reviewerId)).messages).toHaveLength(1);

    yield* updateThread(childId, { reportTo: null });
    yield* notices.recover();
    expect(yield* ownerNotices).toHaveLength(1);
    expect((yield* inboxOf(reviewerId)).messages).toHaveLength(1);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("sends the turns a stop left unreported, also behind a newer turn", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    yield* setup({ threadId: ownerId, on: "never" });
    yield* createThread(reviewerId);
    yield* updateThread(reviewerId, { subscribeTo: [{ threadId: childId }] });
    const missed = [yield* finishTurn(childId, "first"), yield* finishTurn(childId, "second")];
    yield* send(childId, "running");
    for (let index = 0; index < 5; index += 1) yield* send(childId, `waiting-${index}`);
    yield* notices.recover();
    yield* notices.recover();
    const { messages } = yield* inboxOf(reviewerId);
    expect(messages).toHaveLength(2);
    for (const { runId } of missed)
      expect(messages.filter(({ text }) => text.includes(runId))).toHaveLength(1);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("reports a review to the reviewer's owner but not to its subscribers", () =>
  Effect.gen(function* () {
    const notices = yield* ReportToNotices.ReportToNotices;
    yield* setup({ threadId: ownerId, on: "never" });
    yield* createThread(reviewerId, { reportTo: { threadId: ownerId } });
    yield* createThread(auditorId);
    yield* updateThread(reviewerId, { subscribeTo: [{ threadId: childId }] });
    yield* updateThread(auditorId, { subscribeTo: [{ threadId: reviewerId }] });
    yield* notices.handle(yield* finishTurn(childId, "reviewed"));
    const review = (yield* inboxOf(reviewerId)).runs[0]!;
    yield* notices.handle(yield* endRun(review, "completed"));
    expect(yield* ownerNotices).toHaveLength(1);
    expect((yield* inboxOf(auditorId)).messages).toHaveLength(0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["turn", DEFAULT_THREAD_REPORT_ON] as const)(
  "reports an owner review but only forwards ordinary work to subscribers (%s)",
  (on) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      yield* setup({ threadId: ownerId, on });
      yield* createThread(reviewerId);
      yield* updateThread(ownerId, {
        reportTo: { threadId: reviewerId },
        subscribeTo: [{ threadId: childId }],
        subscriptionDeliverWithinMinutes: 5,
      });
      yield* updateThread(reviewerId, {
        subscribeTo: [{ threadId: ownerId }],
        subscriptionDeliverWithinMinutes: 5,
      });
      yield* notices.handle(yield* finishTurn(childId, "work"));
      if (on === DEFAULT_THREAD_REPORT_ON)
        expect(yield* (yield* FyiFlush.make).flush(ownerId)).toBe(true);
      const [review] = (yield* inboxOf(ownerId)).runs;
      expect(review?.status).toBe("starting");
      expect(review?.subscriptionReview).toBe(on === "turn" ? undefined : true);
      yield* notices.handle(yield* endRun(review!, "completed"));
      yield* notices.recover();
      const { messages, runs } = yield* inboxOf(reviewerId);
      expect(messages).toHaveLength(1);
      expect(messages[0]?.text).toContain("which reports to you");
      expect(runs[0]?.inboxFlushAt !== undefined).toBe(on === "turn");
    }).pipe(Effect.provide(layerTest)),
);

it.effect("refuses subscriptions that loop, repeat, cross environments or exceed permissions", () =>
  Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    const leadId = ThreadId.make("thread:lead");
    yield* setup({ threadId: ownerId });
    yield* createThread(leadId);
    yield* createThread(reviewerId, { reportTo: { threadId: leadId } });
    yield* createThread(auditorId, { runtimeMode: "approval-required" });
    const refused = (...args: Parameters<typeof updateThread>) =>
      updateThread(...args).pipe(
        Effect.flip,
        Effect.map((error) => String("cause" in error ? error.cause : error)),
      );
    const to = (threadId: ThreadId) => ({ subscribeTo: [{ threadId }] });

    expect(yield* refused(reviewerId, to(reviewerId))).toContain("cannot subscribe to itself");
    expect(
      yield* refused(reviewerId, { subscribeTo: [{ threadId: childId }, { threadId: childId }] }),
    ).toContain("twice");
    expect(
      yield* refused(reviewerId, {
        subscribeTo: [{ threadId: childId, environmentId: EnvironmentId.make("elsewhere") }],
      }),
    ).toContain("isn't supported yet");
    expect(yield* refused(auditorId, to(childId))).toContain("permission mode");

    // child -> owner -> reviewer -> lead: nothing on the way may report back to the child.
    expect(yield* refused(childId, to(ownerId))).toContain("loop");
    yield* updateThread(reviewerId, to(ownerId));
    expect(yield* refused(childId, to(reviewerId))).toContain("loop");
    expect(yield* refused(leadId, { reportTo: { threadId: childId } })).toContain("loop");
    expect(yield* refused(reviewerId, { reportTo: { threadId: ownerId } })).toContain("loop");
    // Unarchiving brings the subscription back, so an archived thread still counts.
    yield* engine.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("archive:reviewer"),
      threadId: reviewerId,
    });
    expect(yield* refused(childId, to(leadId))).toContain("loop");
    yield* engine.dispatch({
      type: "thread.unarchive",
      commandId: CommandId.make("unarchive:reviewer"),
      threadId: reviewerId,
    });
    // An owner that hears of nothing closes no loop.
    yield* updateThread(reviewerId, { reportTo: { threadId: ownerId, on: "never" } });
  }).pipe(Effect.provide(layerTest)),
);

const linkedReportCase = (
  mode: "subscriber" | "restart" | "unsubscribe" | "new registration" | "old sender",
) => {
  const away = EnvironmentId.make("away");
  let revoked = false;
  let forward: PeerMcpClient["Service"]["call"] | undefined;
  const links = Layer.mergeAll(
    Layer.mock(PeerLinks)({
      disabled: undefined,
      get: (environmentId) => {
        if (revoked) return Effect.succeedNone;
        return Effect.succeedSome({
          environmentId,
          label: "Peer",
          urls: [],
          access: "full-access",
          linkedAt: DateTime.makeUnsafe(0),
          expiresAt: DateTime.makeUnsafe("2100-01-01"),
          lastReachedAt: null,
          lastError: null,
        });
      },
    }),
    Layer.succeed(PeerMcpClient, PeerMcpClient.of({ call: (input) => forward!(input) })),
    NodeCrypto.layerDigest,
  );
  return Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    const service = Layer.mock(ThreadManagementService)({
      getThreadShell: engine.getThreadShell,
      getThreadRecords: engine.getThreadRecords,
      getSubscriptions: engine.getSubscriptions,
      dispatch: engine.dispatch,
    });
    const server = Context.get(
      yield* Layer.build(layerPeerReportMcp.pipe(Layer.provide(service))),
      McpServer.McpServer,
    );
    yield* createThread(childId);
    yield* createThread(ownerId);
    yield* createThread(reviewerId);
    const local = { threadId: ownerId };
    const linked = { threadId: childId, environmentId: away };
    forward = () =>
      Effect.fail(PeerTransportFailure.from({ kind: "unreachable", label: "Peer", urls: [] }));
    yield* updateThread(reviewerId, { subscribeTo: [local, linked] }).pipe(Effect.flip);
    expect((yield* inboxOf(reviewerId)).thread.subscribeTo).toBeUndefined();
    forward = (input) =>
      Effect.gen(function* () {
        const argsIn = input.arguments;
        const call = server.callTool({
          name: input.tool,
          arguments:
            mode === "old sender" && input.tool === PeerReportToTool.name
              ? {
                  ...argsIn,
                  notice: Struct.omit(argsIn.notice as Record<string, unknown>, ["completedAt"]),
                }
              : argsIn,
        });
        if (input.tool === PeerReportToTool.name) {
          yield* call;
          const replay = yield* call;
          expect(replay.isError).toBeFalsy();
          return replay.structuredContent;
        }
        expect(input.tool).toBe(PeerSubscriptionTool.name);
        // A lost acknowledgement replays the same transport notice.
        if (input.arguments.action === "deliver") yield* call;
        const result = yield* call;
        expect(result.isError).toBeFalsy();
        const args = yield* decodePeerResult(
          PeerSubscriptionTool.parametersSchema,
          input.arguments,
        );
        const reply = yield* decodePeerResult(
          PeerSubscriptionTool.successSchema,
          result.structuredContent,
        );
        // A settle owner may hear about this same turn after the subscription has arrived.
        if (args.notice && reply.subscribed) {
          const owner = yield* server.callTool({
            name: PeerReportToTool.name,
            arguments: {
              threadId: args.threadId,
              notice: { ...args.notice, messageId: args.notice.ownerNoticeId },
            },
          });
          expect(owner.isError).toBeFalsy();
        }
        return result.structuredContent;
      }).pipe(
        Effect.orDie,
        Effect.provideService(McpSchema.McpServerClient, testClient),
        Effect.provideService(McpInvocationContext, {
          environmentId: input.environmentId,
          capabilities: new Set(["orchestration"] as const),
          issuedAt: 0,
          requestNamespace: "subscription-test",
          thread: undefined,
          client: {
            sessionId: "peer",
            label: "Peer",
            access: "full-access",
            linked: true,
            senderThread: input.sender,
            narrowedTo: input.limits,
          },
        }),
        Effect.flatMap((reply) => decodePeerResult(input.success, reply)),
      );
    yield* updateThread(reviewerId, {
      subscribeTo: [local, linked],
      subscriptionDeliverWithinMinutes: 60,
    });
    const source = (yield* inboxOf(childId)).thread;
    const registration = source.linkedSubscribers?.[0];
    expect(registration?.threadId).toBe(reviewerId);
    const reciprocal = yield* updateThread(childId, {
      subscribeTo: [{ environmentId: registration!.environmentId, threadId: reviewerId }],
    }).pipe(Effect.flip);
    expect(String("cause" in reciprocal ? reciprocal.cause : reciprocal)).toContain("loop");
    const remote = Context.get(
      yield* Layer.build(
        RemoteReport.layer.pipe(
          Layer.provide(service),
          Layer.provide(
            Layer.succeed(ServerEnvironmentIdentity, { getEnvironmentId: Effect.succeed(away) }),
          ),
        ),
      ),
      RemoteReport.RemoteReportToDelivery,
    );
    const notices = Context.get(
      yield* Layer.build(
        Layer.fresh(ReportToNotices.layer).pipe(
          Layer.provide(layerDatabase),
          Layer.provide(Layer.succeed(RemoteReport.RemoteReportToDelivery, remote)),
        ),
      ),
      ReportToNotices.ReportToNotices,
    );
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    if (mode !== "subscriber") {
      // The simulated source and listener share a database but have different link identities.
      yield* TestClock.adjust(1);
      const now = yield* DateTime.now;
      const reportTo = {
        threadId: reviewerId,
        environmentId: registration!.environmentId,
        boundAt: DateTime.formatIso(now),
      };
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            type: "thread.metadata-updated",
            id: EventId.make("event:linked-owner"),
            threadId: childId,
            occurredAt: now,
            payload: { ...source, reportTo },
          },
        ],
      });
      yield* updateThread(reviewerId, { subscriptionDeliverWithinMinutes: 5 });
      yield* createThread(auditorId);
      yield* updateThread(auditorId, {
        subscribeTo: [{ threadId: reviewerId }],
        subscriptionDeliverWithinMinutes: 5,
      });
      const ended = yield* finishTurn(childId, "shared");
      yield* notices.handle(ended);
      yield* TestClock.adjust("2 minutes");
      if (mode === "new registration") {
        yield* updateThread(childId, {}).pipe(
          Effect.provideService(Registration, {
            entry: { ...registration!, boundAt: DateTime.formatIso(yield* DateTime.now) },
            remove: false,
          }),
        );
      }
      yield* remote.start();
      yield* outbox.awaitSettled(
        EffectOutbox.peerReportEffectPrefix(registration!, "send") +
          subscriptionNoticeId(reviewerId, childId, ended.runId),
      );
      const { messages, runs } = yield* inboxOf(reviewerId);
      expect(messages).toHaveLength(1);
      expect(messages[0]?.text).toContain("which reports to you");
      expect(runs).toHaveLength(1);
      if (mode === "new registration" || mode === "old sender") {
        expect(runs[0]?.inboxFlushAt).toBeUndefined();
        return;
      }
      expect(runs[0]?.subscriptionReview).toBeUndefined();
      const deadline = DateTime.add(ended.occurredAt, { minutes: 5 });
      expect(runs[0]?.inboxFlushAt).toEqual(deadline);
      const flush = yield* FyiFlush.make;
      yield* updateThread(reviewerId, { subscriptionDeliverWithinMinutes: 60 });
      expect(yield* flush.nextDeadline(reviewerId)).toEqual(deadline);
      if (mode === "restart") {
        yield* flush.start();
        yield* TestClock.adjust("2 minutes");
        expect((yield* inboxOf(reviewerId)).runs[0]?.status).toBe("queued");
        yield* TestClock.adjust("1 minute");
        const store = yield* ProjectionStore.ProjectionStoreV2;
        expect((yield* inboxOf(reviewerId)).runs.map((run) => run.status)).toEqual(["starting"]);
        const review = yield* store.getRun(reviewerId, runs[0]!.id);
        expect(review).toMatchObject({ status: "starting", subscriptionReview: true });
        yield* notices.handle(yield* endRun(review!, "completed"));
        expect((yield* inboxOf(auditorId)).messages).toHaveLength(0);
        yield* notices.recover();
        expect((yield* inboxOf(auditorId)).messages).toHaveLength(0);
        return;
      }
      revoked = true;
      expect(yield* flush.flush(reviewerId)).toBe(false);
      revoked = false;
      yield* engine.dispatch({
        type: "thread.settle",
        commandId: CommandId.make("settle:linked-owner"),
        threadId: reviewerId,
      });
      yield* flush.start();
      yield* TestClock.adjust("4 minutes");
      expect(yield* flush.nextDeadline(reviewerId)).toBeUndefined();
      expect((yield* inboxOf(reviewerId)).runs[0]?.status).toBe("queued");
      yield* updateThread(reviewerId, { subscribeTo: [] });
      const after = yield* inboxOf(reviewerId);
      expect(after.runs[0]?.status).toBe("queued");
      expect(after.runs[0]?.inboxFlushAt).toBeUndefined();
      return;
    }
    // Build the subscription index from disk only after both forks exist, as on restart.
    const point = yield* finishTurn(childId, "fork-point");
    const forks = [ThreadId.make("ordinary-fork"), ThreadId.make("side-chat")];
    for (const targetThreadId of forks) {
      yield* engine.dispatch({
        type: "thread.fork",
        commandId: CommandId.make(`fork:${targetThreadId}`),
        sourceThreadId: childId,
        targetThreadId,
        sourcePoint: { type: "run", runId: point.runId },
        sideChat: targetThreadId === forks[1],
        createdBy: "user",
        creationSource: "web",
      });
    }
    const rebuilt = yield* engine.getSubscriptions;
    expect(rebuilt.linkedSources.has(childId)).toBe(true);
    for (const fork of forks) {
      const ended = yield* finishTurn(fork, `private-${fork}`);
      yield* notices.handle(ended);
      const job =
        EffectOutbox.peerReportEffectPrefix(registration!, "send") +
        subscriptionNoticeId(reviewerId, fork, ended.runId);
      expect(yield* outbox.get(job)).toEqual(Option.none());
      expect(rebuilt.linkedSources.has(fork)).toBe(false);
      expect((yield* inboxOf(fork)).thread.linkedSubscribers).toBeUndefined();
    }
    expect((yield* inboxOf(childId)).thread.linkedSubscribers).toEqual([registration]);
    const enqueue = (id: string) =>
      Effect.gen(function* () {
        const route = (yield* inboxOf(childId)).thread.linkedSubscribers![0]!;
        const ended = yield* finishTurn(childId, id);
        yield* notices.handle(ended);
        yield* notices.handle(ended);
        const job =
          EffectOutbox.peerReportEffectPrefix(route, "send") +
          subscriptionNoticeId(reviewerId, childId, ended.runId);
        expect(Option.isSome(yield* outbox.get(job))).toBe(true);
        return job;
      });
    // Work accumulates while delivery is stopped. The local report still arrives.
    const missed = [yield* enqueue("missed-1"), yield* enqueue("missed-2")];
    for (const id of missed)
      expect(Option.getOrThrow(yield* outbox.get(id)).status).toBe("pending");
    yield* notices.handle(yield* finishTurn(ownerId, "local-turn"));
    expect((yield* inboxOf(reviewerId)).messages).toHaveLength(1);
    yield* remote.start();
    for (const id of missed) yield* outbox.awaitSettled(id);
    const { messages, runs } = yield* inboxOf(reviewerId);
    expect(messages).toHaveLength(3);
    expect(runs).toHaveLength(3);
    expect(runs.every((run) => run.inboxOnly && run.inboxFlushAt != null)).toBe(true);
    const received = messages.filter((message) => message.linkedSender?.environmentId === away);
    expect(new Set(received.map((message) => message.id)).size).toBe(2);
    const first = runs[0]!;
    const lead = messages.find((message) => message.id === first.userMessageId)!;
    expect(queuedAgentReportBatch({ messages, runs }, first, lead)).toHaveLength(2);
    revoked = true;
    yield* updateThread(reviewerId, { subscribeTo: [local] });
    revoked = false;
    const remaining = (yield* inboxOf(reviewerId)).runs.filter((run) => run.status === "queued");
    expect(remaining).toHaveLength(1);
    expect(remaining[0]?.userMessageId).toContain(encodeURIComponent(ownerId));
    yield* outbox.awaitSettled(yield* enqueue("removed"));
    expect((yield* inboxOf(reviewerId)).messages).toHaveLength(3);
    expect((yield* inboxOf(childId)).thread.linkedSubscribers).toEqual([]);

    yield* updateThread(reviewerId, { subscribeTo: [linked] });
    yield* outbox.awaitSettled(yield* enqueue("before-revocation"));
    const queued = () =>
      inboxOf(reviewerId).pipe(Effect.map(({ runs }) => runs.filter((r) => r.status === "queued")));
    expect(yield* queued()).toHaveLength(1);
    revoked = true;
    expect(yield* (yield* FyiFlush.make).flush(reviewerId)).toBe(false);
    expect(yield* queued()).toHaveLength(0);
    yield* outbox.awaitSettled(yield* enqueue("after-revocation"));
    expect((yield* inboxOf(reviewerId)).messages).toHaveLength(4);
  }).pipe(Effect.scoped, Effect.provide(layerTest.pipe(Layer.provideMerge(links))));
};

it.effect("registers a linked source, batches its replay once and stops after removal", () =>
  linkedReportCase("subscriber"),
);

it.effect.each(["restart", "unsubscribe", "new registration", "old sender"] as const)(
  "applies only an eligible subscription deadline to the linked owner's single FYI (%s)",
  linkedReportCase,
);
