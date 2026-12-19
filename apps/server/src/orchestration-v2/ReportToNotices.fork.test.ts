import { limitRecoveryCommand } from "./UsageLimitRecoveryWorker.ts";
import { ROUTER_WORK_QUOTA_PAUSE } from "./RouterQuotaPause.fork.ts";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  DEFAULT_THREAD_REPORT_ON,
  EventId,
  EnvironmentId,
  MessageId,
  NodeId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2RuntimeRequest,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderTurnId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type ThreadReportTo,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { notificationTurnItem } from "@t3tools/provider-core/server/notification";
import { McpSchema, McpServer, Toolkit } from "effect/ai";
import * as Deferred from "effect/Deferred";
import * as Schema from "effect/Schema";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as TestClock from "effect/testing/TestClock";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";

import * as SqlitePersistence from "../persistence/Sqlite.ts";

import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as Context from "effect/Context";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ServerSettings from "../serverSettings.ts";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";
import { OrchestrationEffectWorkerV2 } from "./EffectWorker.ts";
import * as FyiFlush from "./FyiFlush.fork.ts";
import {
  nextTurnSelectionHarness,
  queueReportingNotice,
} from "./SteeringCompletion.integration.fork.testkit.ts";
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
  reportToDeliveryFailureItemId,
  reportToHoldNoticePrefix,
} from "./ReportToDeliveryFailure.fork.ts";
import { codexHoldKey } from "./CodexHoldNotice.fork.ts";
import { claudeHoldNoticeIds } from "./HoldNotice.fork.ts";
import * as RemoteReport from "../peer/RemoteReportToDelivery.fork.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import { McpInvocationContext } from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import { peerReportTo, peerReporters } from "../mcp/toolkits/thread/peerReportTo.fork.ts";
import { PeerReportersTool, PeerReportToTool } from "../peer/reportToProtocol.fork.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import { PeerMcpClient, transportFailure } from "../peer/PeerMcpClient.ts";
import * as ReportToNotices from "./ReportToNotices.fork.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";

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
      Layer.mock(RemoteReport.RemoteReportToDelivery)({}),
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
            getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
            planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
            openSession: () => Effect.die("reportTo tests must not open a provider process"),
          } as ProviderAdapter.ProviderAdapterV2["Service"],
        ]),
        { databaseLayer: layerDatabase, runEffectWorker: false },
      ),
    ),
  ),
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

const send = (
  threadId: ThreadId,
  id: string,
  inboxSource?: "server" | "mcp",
  inboxFlushAt?: DateTime.Utc,
) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (orchestrator) =>
    orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`dispatch:${id}`),
      messageId: MessageId.make(id),
      threadId,
      text: `Work ${id}`,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: inboxSource ? "agent" : "user",
      creationSource: inboxSource ?? "web",
      inboxOnly: inboxSource ? true : undefined,
      ...(inboxFlushAt === undefined ? {} : { inboxFlushAt }),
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

const releaseCodexHold = (held: Effect.Success<ReturnType<typeof persistCodexHold>>) =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const released = {
      ...held,
      id: EventId.make("event:codex-admission-released"),
      occurredAt: yield* DateTime.now,
      payload: { ...held.payload, status: "running", codexUsageHold: null },
    } satisfies OrchestrationV2DomainEvent;
    yield* sink.write({ events: [released] });
    return released;
  });

const persistClaudeHold = (run: OrchestrationV2Run, minutes = 10) =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const until = DateTime.formatIso(DateTime.add(now, { minutes }));
    const hold = {
      type: "turn-item.updated",
      id: EventId.make("event:hold"),
      threadId: childId,
      occurredAt: now,
      payload: {
        type: "system_notice",
        id: TurnItemId.make("item:hold"),
        threadId: childId,
        runId: run.id,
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
    return hold;
  });

const releaseClaudeHold = (hold: Effect.Success<ReturnType<typeof persistClaudeHold>>) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const ended = {
      ...hold,
      id: EventId.make("event:hold-released"),
      occurredAt: now,
      payload: { ...hold.payload, status: "completed", completedAt: now, updatedAt: now },
    } satisfies OrchestrationV2DomainEvent;
    yield* (yield* EventSink.EventSinkV2).write({ events: [ended] });
    return ended;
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
  "keeps a default turn report in the owner's FYI inbox and wakes at %s",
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
      expect(after.thread.settledAt).toBeNull();
      expect(
        after.runs.find((candidate) => candidate.userMessageId === reports[1]?.id),
      ).toMatchObject({
        status: "starting",
      });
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

const PeerReportToolkit = Toolkit.make(PeerReportToTool, PeerReportersTool);
const layerPeerReportMcp = McpHttpServer.toolkitRegistration(
  PeerReportToolkit,
  McpToolAccess.toLayer(PeerReportToolkit, {
    t3_peer_report_to: peerReportTo,
    t3_peer_reporters: peerReporters,
  }),
).pipe(Layer.provideMerge(McpHttpServer.layerInProcessMcpServer));

const decodePeerResult = <S extends Schema.Decoder<unknown>>(schema: S, result: unknown) =>
  Schema.decodeUnknownEffect(schema)(result).pipe(Effect.orDie);

const sourceId = EnvironmentId.make("reporter-environment");
const destinationId = EnvironmentId.make("owner-environment");

const linkedReports = (
  engine: Orchestrator.OrchestratorV2Shape,
  fault: (call: number, cancel: unknown) => "offline" | "lost" | undefined,
) =>
  Effect.gen(function* () {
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
    const client = McpSchema.McpServerClient.of({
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
    const sendReceipt = yield* Deferred.make<void>();
    let calls = 0;
    const mockPeer = PeerMcpClient.of({
      call: (input) =>
        Effect.gen(function* () {
          const failure = fault(++calls, input.arguments.cancel);
          if (failure === "offline")
            return yield* transportFailure.unreachable("The test peer is asleep.");
          expect(input.environmentId).toBe(destinationId);
          const result = yield* server
            .callTool({ name: input.tool, arguments: input.arguments })
            .pipe(
              Effect.provideService(McpSchema.McpServerClient, client),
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
          if (failure === "lost") return yield* transportFailure.replyLost;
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
    return { notices, remote, mockPeer, sendReceipt, calls: () => calls };
  });

it.live.each(["turn", DEFAULT_THREAD_REPORT_ON, "never", "hold-mode-change"] as const)(
  "delivers a linked %s report once after an outage and a lost reply",
  (mode) =>
    Effect.gen(function* () {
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
      const { notices, remote, sendReceipt, calls } = yield* linkedReports(engine, (call) =>
        call === 1 ? "offline" : call === 2 ? "lost" : undefined,
      );
      yield* send(childId, "remote-work");
      const [run] = yield* childRuns;
      const held =
        mode === "never" || mode === "hold-mode-change" ? yield* persistCodexHold(run!) : undefined;
      if (held !== undefined) yield* send(ownerId, "busy-linked-owner");
      yield* notices.handle(held ?? (yield* endRun(run!, "completed")));
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const reporter = yield* projections.findThread(childId);
      expect(reporter?.reportTo?.environmentId).toBe(destinationId);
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
                      `After ${calls()} peer calls the report has no receipt. ${lastError ?? "No recorded dispatch error."}`,
                    ),
                  );
                }),
              ),
            ),
          );
          yield* outbox.awaitSettled(effectId).pipe(Effect.timeout("5 seconds"));
          expect(Option.getOrThrow(yield* outbox.get(effectId)).status).toBe("succeeded");
          expect(calls()).toBe(3);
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

const linkedOwner = Effect.gen(function* () {
  const owner = yield* nextTurnSelectionHarness("owner", { runContinuationWorker: false });
  const receiver = yield* Layer.build(
    Layer.fresh(
      FyiFlush.layer.pipe(
        Layer.provideMerge(owner.layer),
        Layer.provide(ProjectionStore.layer.pipe(Layer.provide(owner.databaseLayer))),
      ),
    ),
  );
  const engine = Context.get(receiver, Orchestrator.OrchestratorV2);
  const worker = Context.get(receiver, OrchestrationEffectWorkerV2);
  yield* owner.createThread.pipe(Effect.provide(receiver));
  yield* Context.get(receiver, FyiFlush.FyiFlush).start();
  yield* setup({ threadId: ownerId, environmentId: destinationId, on: "never" });
  const reporter = yield* (yield* ProjectionStore.ProjectionStoreV2).findThread(childId);
  return { owner, receiver, engine, worker, reportTo: reporter!.reportTo! };
});

// wait-reports: a crash can leave the original send pending before the first delivery attempt.
it.effect.each([5, 20])(
  "keeps the linked hold deadline when delivery starts %i minutes late",
  (minutes) =>
    Effect.gen(function* () {
      const { owner, worker, engine } = yield* linkedOwner;
      const { notices, remote, sendReceipt } = yield* linkedReports(engine, () => undefined);
      yield* send(childId, "held-work");
      yield* notices.handle(yield* persistCodexHold((yield* childRuns)[0]!));
      yield* TestClock.adjust(minutes * 60_000);
      yield* notices.recover();
      yield* remote.start();
      yield* Deferred.await(sendReceipt);
      if (minutes < 15) {
        const { runs } = yield* engine.getThreadProjection(ownerId);
        expect(DateTime.toEpochMillis(runs[0]!.inboxFlushAt!)).toBe(15 * 60_000);
        yield* TestClock.setTime(15 * 60_000);
      } else {
        yield* TestClock.adjust(0);
      }
      yield* worker.drain();
      expect(owner.started.map(({ message }) => message.text)).toEqual([
        expect.stringContaining("is held"),
      ]);
      expect((yield* engine.getThreadShell(ownerId))?.agentInbox).toBeUndefined();
    }).pipe(
      Effect.provide(Layer.mergeAll(layerTest, NodeCrypto.layerDigest, ServerSettings.layerTest())),
    ),
);

// wait-reports, reporting-owner, fyi-wake: the receiver’s timer keeps running while the link is down.
const linkedOutages = [
  "prolonged",
  "short",
  "still held",
  "connected",
  "earlier FYI",
  "Claude released",
  "Claude held",
] as const;
it.effect.each(linkedOutages)(
  "delivers only a continuing hold across a linked outage (%s)",
  (scenario) =>
    Effect.gen(function* () {
      const { owner, receiver, engine, worker, reportTo } = yield* linkedOwner;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      let offline = false;
      const missed: unknown[] = [];
      const { remote, notices, mockPeer } = yield* linkedReports(engine, (_, cancel) => {
        if (!offline) return undefined;
        missed.push(cancel);
        return "offline";
      });
      yield* remote.start();
      yield* send(childId, "held-work");
      const run = (yield* childRuns)[0]!;
      const claude = scenario === "Claude released" || scenario === "Claude held";
      const held = claude ? yield* persistClaudeHold(run, 60) : yield* persistCodexHold(run);
      yield* notices.handle(held);
      const id =
        held.type === "turn-item.updated"
          ? claudeHoldNoticeIds(childId, run.id, held.payload.keepWarm).messageId
          : MessageId.make(
              reportToHoldNoticePrefix(childId) +
                codexHoldKey(held.runId, held.payload.codexUsageHold),
            );
      const sent = EffectOutbox.peerReportEffectPrefix(reportTo, "send", !claude) + id;
      const cancel = EffectOutbox.peerReportEffectPrefix(reportTo, "cancel", !claude) + id;
      yield* outbox.awaitSettled(sent);
      expect(Option.getOrThrow(yield* outbox.get(sent))).toMatchObject({
        status: "succeeded",
        attemptCount: 1,
      });
      const accepted = yield* engine.getThreadProjection(ownerId);
      expect(accepted.messages[0]?.linkedSender).toMatchObject({
        environmentId: sourceId,
        threadId: childId,
      });
      const wait = accepted.runs[0]!;
      expect(wait).toMatchObject({
        status: "queued",
        inboxOnly: true,
        userMessageId: accepted.messages[0]!.id,
      });
      const deadline = DateTime.toEpochMillis(wait.inboxFlushAt!);
      expect(deadline).toBe(15 * 60_000);
      expect((yield* engine.getThreadShell(ownerId))?.agentInbox?.count).toBe(1);

      // Only the early-flush control has another deadline.
      const other = MessageId.make("other-child");
      yield* queueReportingNotice(ownerId, other, "Other child finished", true).pipe(
        Effect.provide(receiver),
      );
      const early = scenario === "earlier FYI";
      yield* send(
        ownerId,
        "unrelated",
        "mcp",
        early ? DateTime.makeUnsafe(120_000) : undefined,
      ).pipe(Effect.provide(receiver));
      const snapshot = Effect.gen(function* () {
        yield* worker.drain();
        const { runs, messages } = yield* engine.getThreadProjection(ownerId);
        return {
          inbox: (yield* engine.getThreadShell(ownerId))?.agentInbox?.count ?? 0,
          queued: runs
            .filter((run) => run.status === "queued")
            .map((run) => run.userMessageId)
            .sort(),
          wakes: runs
            .filter((run) => run.status === "starting" || run.status === "running")
            .map(
              (run) =>
                messages.find((message) => message.id === run.userMessageId)?.linkedSender
                  ?.threadId ?? run.userMessageId,
            ),
          prompts: owner.started.map((turn) => turn.message.text),
        };
      });
      const quiet = { inbox: 2, queued: [other, "unrelated"], wakes: [], prompts: [] };
      const pending = { ...quiet, inbox: 3, queued: [...quiet.queued, wait.userMessageId].sort() };
      expect(yield* snapshot).toEqual(pending);
      const continuing =
        scenario === "still held" || scenario === "connected" || scenario === "Claude held";
      offline = scenario !== "connected";
      yield* TestClock.adjust("1 minute");
      if (!continuing) {
        const released =
          held.type === "turn-item.updated"
            ? yield* releaseClaudeHold(held)
            : yield* releaseCodexHold(held);
        expect(DateTime.toEpochMillis(released.occurredAt)).toBe(60_000);
        yield* notices.handle(released);
        yield* TestClock.adjust(1);
        if (!claude) expect(missed).toEqual([id]);
      }
      if (scenario === "short") {
        expect(yield* snapshot).toEqual(pending);
        offline = false;
        yield* TestClock.adjust("1 second");
        expect(Option.getOrThrow(yield* outbox.get(cancel))).toMatchObject({
          status: "succeeded",
          attemptCount: 2,
        });
        expect(
          (yield* engine.getThreadProjection(ownerId)).runs.find((run) => run.id === wait.id)
            ?.status,
        ).toBe("cancelled");
      }
      yield* TestClock.setTime(deadline - 1);
      if (scenario === "prolonged") {
        expect(missed).toEqual(Array(30).fill(id));
        const exhausted = Option.getOrThrow(yield* outbox.get(cancel));
        // The final failed call records a warning and settles the job.
        expect(exhausted).toMatchObject({ attemptCount: 30, status: "succeeded" });
        expect(Date.parse(exhausted.createdAt)).toBe(60_000);
        expect(Date.parse(exhausted.completedAt!)).toBeGreaterThan(60_000);
        expect(Date.parse(exhausted.completedAt!)).toBeLessThan(deadline);
        const warning = yield* (yield* ProjectionStore.ProjectionStoreV2).getTurnItem({
          threadId: childId,
          itemId: reportToDeliveryFailureItemId(id),
        });
        expect(warning).toMatchObject({ title: "Report delivery issue" });
      }
      const earlier = {
        inbox: 0,
        queued: [],
        wakes: ["unrelated"],
        prompts: [expect.stringContaining("Work unrelated")],
      };
      if (early) {
        expect(yield* snapshot).toEqual({ ...earlier, inbox: 1, queued: [wait.userMessageId] });
      } else {
        expect(yield* snapshot).toEqual(scenario === "short" ? quiet : pending);
      }
      yield* TestClock.adjust(1);
      const atDeadline = yield* snapshot;
      if (scenario === "Claude released") {
        // Claude also sends a legacy cancellation before the poll grace expires.
        yield* TestClock.adjust("15 minutes");
        expect(missed.filter((messageId) => messageId === id)).toHaveLength(30);
      }
      if (scenario === "still held" || scenario === "Claude held") {
        // Connectivity may return after the ordinary retry window for the confirmation, too.
        yield* TestClock.adjust("15 minutes");
        expect(missed.length).toBeGreaterThan(30);
        expect(yield* snapshot).toEqual(quiet);
      }
      offline = false;
      const reachable = yield* mockPeer.call({
        environmentId: destinationId,
        tool: PeerReportToTool.name,
        success: PeerReportToTool.successSchema,
        arguments: { threadId: ownerId },
        limits: { runtimeMode: "full-access", interactionMode: "default" },
      });
      expect(reachable.threadId).toBe(ownerId);
      yield* notices.recover();
      yield* TestClock.adjust("1 minute");
      yield* outbox.awaitSettled(sent);
      if (!continuing) yield* outbox.awaitSettled(cancel);
      expect(Option.isNone(yield* outbox.nextClaimableAt({ peerReportOnly: true }))).toBe(true);
      const recovered = yield* snapshot;
      const alert = {
        inbox: 0,
        queued: [],
        wakes: [childId],
        prompts: [expect.stringContaining("is held")],
      };
      const withoutHold = early ? earlier : quiet;
      expect({ atDeadline, recovered }).toEqual({
        atDeadline: scenario === "connected" ? alert : withoutHold,
        recovered: continuing ? alert : withoutHold,
      });
      if (!continuing && !early) {
        yield* send(ownerId, "next-turn").pipe(Effect.provide(receiver));
        yield* worker.drain();
      }
      expect(owner.started).toHaveLength(1);
      const prompt = owner.started[0]!.message.text;
      // Claude's explanation repeats "is held" in the body of a single notice.
      const header = claude ? /which reports to you, is held/g : /is held/g;
      expect(prompt.match(header) ?? []).toHaveLength(continuing ? 1 : 0);
      expect(prompt).toContain("Other child finished");
      expect(prompt).toContain("Work unrelated");
    }).pipe(
      Effect.provide(Layer.mergeAll(layerTest, NodeCrypto.layerDigest, ServerSettings.layerTest())),
    ),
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
      yield* send(childId, "passive-fyi", "server");
      const [first, second, pendingFyi] = yield* childRuns;
      expect(pendingFyi).toMatchObject({ status: "queued", inboxOnly: true });
      yield* notices.handle(yield* endRun(first!, "completed"));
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
      yield* setup({ threadId: ownerId });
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
                message: "Quota exhausted.",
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
    yield* setup({ threadId: ownerId, on });
    if (on === "never") yield* send(ownerId, "busy-with-reporting-off");
    yield* send(childId, "held-work");
    const [heldRun] = yield* childRuns;
    const hold = yield* persistClaudeHold(heldRun!);
    yield* notices.handle(hold);
    const [notice] = yield* ownerNotices;
    expect(notice?.text).toContain("is held");
    const { runs } = yield* engine.getThreadProjection(ownerId);
    const noticeRun = runs.find((run) => run.userMessageId === notice?.id);
    expect(noticeRun?.inboxOnly).toBeUndefined();
    expect(noticeRun?.status).toBe(on === "never" ? "queued" : "starting");
    if (on === "never") {
      const ended = yield* releaseClaudeHold(hold);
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
  },
] as const)("describes $name as $state", ({ hold, state, says }) => {
  const notice = ReportToNotices.keepWarmHoldNotice({
    releaseAt: "2026-12-08T03:00:00.000Z",
    ...hold,
  });
  expect(notice.state).toBe(state);
  for (const text of says) expect(notice.body).toContain(text);
  expect(notice.body).not.toContain("unknown");
  if (state === "stalled") expect(notice.body).not.toContain("then move it");
});

it.effect.each(["turn", "never"] as const)(
  "notifies an owner in %s mode about a persisted Codex hold",
  (on) =>
    Effect.gen(function* () {
      const notices = yield* ReportToNotices.ReportToNotices;
      const engine = yield* Orchestrator.OrchestratorV2;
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

      yield* notices.handle(yield* releaseCodexHold(held));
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
