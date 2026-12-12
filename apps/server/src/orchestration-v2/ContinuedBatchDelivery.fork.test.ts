import { assert, it } from "@effect/vitest";
import {
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as ServerSettings from "../serverSettings.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";

// Incident (Dec 11, 2026, "rebase wake A" builder thread): Dec 7 FYIs batched into a Dec 9 steer
// whose prompt Claude persisted were held as unconfirmed by the 18:33Z restart, although its
// continuation resumed that same session; nothing started or reported them for a day.
const threadId = ThreadId.make("thread:continued-batch");
const instanceId = ProviderInstanceId.make("claudeAgent");
const driver = ProviderDriverKind.make("claudeAgent");
const providerThreadId = ProviderThreadId.make("provider-thread:continued-batch");
const sessionId = ProviderSessionId.make("session:continued-batch");
const leadId = RunId.make("run:steer-16");
const leadAttemptId = RunAttemptId.make("attempt:steer-16");
const fyiIds = [13, 14, 15].map((ordinal) => RunId.make(`run:fyi-${ordinal}`));
const fyiSentAt = DateTime.makeUnsafe("2026-12-07T20:25:55.000Z");
const steerAt = DateTime.makeUnsafe("2026-12-09T23:22:42.000Z");

const fyi = (id: RunId, ordinal: number) => ({
  id,
  ordinal,
  providerInstanceId: instanceId,
  modelSelection: { instanceId, model: "claude-opus-5-5" },
  providerThreadId,
  userMessageId: MessageId.make(`message:${id}`),
  status: "cancelled",
  inboxOnly: true,
  activeAttemptId: null,
  rootNodeId: null,
  requestedAt: fyiSentAt,
  startedAt: null,
  completedAt: steerAt,
});

function batchedSteerTurn(): OrchestrationV2ThreadProjection {
  return {
    thread: {
      id: threadId,
      projectId: ProjectId.make("project:continued-batch"),
      providerInstanceId: instanceId,
      archivedAt: null,
      deletedAt: null,
      lineage: { parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
    },
    runs: [
      ...fyiIds.map((id, index) => fyi(id, 13 + index)),
      {
        id: leadId,
        ordinal: 16,
        providerInstanceId: instanceId,
        modelSelection: { instanceId, model: "claude-opus-5-5" },
        providerThreadId,
        activeAttemptId: leadAttemptId,
        rootNodeId: null,
        userMessageId: MessageId.make("message:steer-16"),
        nowDelivery: true,
        queuedReportMessageIds: fyiIds.map((id) => MessageId.make(`message:${id}`)),
        queuedBatchMembers: fyiIds.map((runId) => ({ runId, queuePosition: null })),
        status: "running",
        requestedAt: steerAt,
        startedAt: steerAt,
        completedAt: null,
      },
    ],
    providerThreads: [
      {
        id: providerThreadId,
        appThreadId: threadId,
        ownerNodeId: null,
        driver,
        providerInstanceId: instanceId,
        providerSessionId: sessionId,
        nativeThreadRef: { driver, nativeId: "native-session", strength: "strong" },
        status: "active",
      },
    ],
    providerSessions: [
      { id: sessionId, driver, providerInstanceId: instanceId, status: "running" },
    ],
    // Claude publishes only a local turn ID until the model answers, and the router never let it.
    providerTurns: [
      {
        id: ProviderTurnId.make("turn:steer-16"),
        providerThreadId,
        runAttemptId: leadAttemptId,
        nativeTurnRef: { driver, nativeId: "turn:local-placeholder", strength: "weak" },
        status: "running",
      },
    ],
    runtimeRequests: [],
    attempts: [],
    nodes: [],
    subagents: [],
    messages: [],
    turnItems: [],
  } as unknown as OrchestrationV2ThreadProjection;
}

const restart = Effect.fn("restart")(function* (
  projection: OrchestrationV2ThreadProjection,
  trigger: "startup" | "shutdown",
  continueThreadsAfterServerUpdate = true,
) {
  const commits: Parameters<EventSink.EventSinkV2["Service"]["commitCommand"]>[0][] = [];
  const written: Array<EffectOutbox.PendingOrchestrationEffectV2> = [];
  const recovery = yield* ProviderRuntimeRecovery.make.pipe(
    Effect.provide(
      Layer.mergeAll(
        ServerSettings.layerTest({ continueThreadsAfterServerUpdate }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRecoveryThreadIds: () => Effect.succeed([threadId]),
          getRuntimeRecoveryProjection: () => Effect.succeed(projection),
          getThreadRecords: () => Effect.succeed(projection),
          getMessagesById: () => Effect.succeed(new Map()),
        }),
        Layer.mock(EventSink.EventSinkV2)({
          retireReportSteersAfterProcessLoss: Effect.succeed(0),
          writeWithEffects: (input) =>
            Effect.sync(() => {
              written.push(...input.effects);
              return [];
            }),
          commitCommand: (input) =>
            Effect.sync(() => {
              commits.push(input);
              return { committed: true, cancelledEffectCount: 0 } as never;
            }),
        }),
        IdAllocator.layer,
        Layer.mock(EffectWorker.OrchestrationEffectWorkerV2)({
          runRecoveryOnce: Effect.succeed(false),
        }),
        Layer.mock(EffectOutbox.EffectOutboxV2)({
          get: (id) =>
            Effect.succeed(
              Option.map(
                Option.fromNullishOr(written.find((effect) => effect.id === id)),
                ({ id, commandId, threadId, request }): EffectOutbox.OrchestrationEffectV2 => ({
                  id,
                  commandId,
                  threadId,
                  request,
                  status: "pending",
                  attemptCount: 0,
                  availableAt: "2026-12-11T18:33:43.000Z",
                  leaseOwner: null,
                  createdAt: "2026-12-11T18:33:43.000Z",
                  updatedAt: "2026-12-11T18:33:43.000Z",
                  completedAt: null,
                  lastError: null,
                }),
              ),
            ),
          listByCommandId: () => Effect.succeed([]),
          reconcileAfterProcessLoss: Effect.succeed({ requeued: 0, cancelled: 0 }),
        }),
      ),
    ),
  );
  if (trigger === "shutdown") yield* recovery.prepareForShutdown;
  yield* recovery.reconcile(trigger);
  const continuedSources = [...written, ...commits.flatMap((commit) => commit.effects)].flatMap(
    (effect) =>
      effect.request.type === "provider-runtime.continue" ? [effect.request.sourceRunId] : [],
  );
  const events = commits.flatMap((commit) => commit.events);
  const cut = events.find((event) => event.type === "run.updated" && event.payload.id === leadId);
  return {
    continued: continuedSources.includes(leadId),
    continuedSources,
    events,
    cutLead: cut?.type === "run.updated" ? cut.payload : undefined,
  };
});

it.effect.each(["startup", "shutdown"] as const)(
  "delivers FYIs batched into a cut turn with its restart continuation (%s)",
  (trigger) =>
    Effect.gen(function* () {
      const { continued, cutLead } = yield* restart(batchedSteerTurn(), trigger);
      assert.isTrue(continued);
      assert.isDefined(cutLead);
      // EventSink restores, and holds as unconfirmed, only the members a cut lead still lists.
      assert.isUndefined(cutLead?.queuedBatchMembers);
    }),
);

it.effect.each([
  ["nothing continues it", false, false],
  ["the provider dropped its prompt", true, true],
] as const)("keeps a cut batch held when %s", ([_case, continues, promptDropped]) =>
  Effect.gen(function* () {
    const base = batchedSteerTurn();
    const projection = {
      ...base,
      providerTurns: [{ ...base.providerTurns[0]!, promptDropped: promptDropped || undefined }],
    } as unknown as OrchestrationV2ThreadProjection;
    const { continued, cutLead } = yield* restart(projection, "startup", continues);
    assert.equal(continued, continues);
    assert.deepEqual(
      cutLead?.queuedBatchMembers?.map(({ runId }) => runId),
      fyiIds,
    );
  }),
);

it.effect("keeps the FYIs delivered when a second restart cuts the continuation first", () =>
  Effect.gen(function* () {
    const first = yield* restart(batchedSteerTurn(), "startup");
    // The continuation was admitted but a second restart came before the provider took it. It is
    // continued again on the session that already holds the lead's prompt and the FYIs, which
    // therefore stay delivered: nothing restores them, and nothing drops them.
    const base = batchedSteerTurn();
    const continuationId = RunId.make("run:continuation-17");
    const projection = {
      ...base,
      runs: [
        ...base.runs.slice(0, 3),
        first.cutLead,
        {
          ...base.runs[3]!,
          id: continuationId,
          ordinal: 17,
          activeAttemptId: RunAttemptId.make("attempt:continuation-17"),
          userMessageId: MessageId.make("message:restart-continuation"),
          restartContinuationOfRunId: leadId,
          nowDelivery: undefined,
          queuedReportMessageIds: undefined,
          queuedBatchMembers: undefined,
          status: "starting",
          startedAt: null,
        },
      ],
      providerThreads: [{ ...base.providerThreads[0]!, status: "idle" }],
      providerSessions: [{ ...base.providerSessions[0]!, status: "stopped" }],
      providerTurns: [{ ...base.providerTurns[0]!, status: "cancelled" }],
    } as unknown as OrchestrationV2ThreadProjection;
    const second = yield* restart(projection, "startup");
    assert.deepEqual(second.continuedSources, [continuationId]);
    assert.isFalse(
      second.events.some(
        (event) =>
          event.type === "run.updated" &&
          (fyiIds.includes(event.payload.id) || event.payload.queuedBatchMembers !== undefined),
      ),
    );
  }),
);
