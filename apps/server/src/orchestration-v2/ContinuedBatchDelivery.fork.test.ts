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
import { requeueContinuedBatch } from "./ContinuedBatchDelivery.fork.ts";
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
const continuationId = RunId.make("run:continuation-17");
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

// A continuation that falls back to a fresh session gets a summary handoff without notification
// items, so the FYIs delivered with its lead must be queued again for the next turn. A report and a
// delegated completion settle through their own notices, and an agent message batched as a
// user_message item rides in the summary, so none of those three is queued again.
const otherMembers = ["report", "completion", "agent-message"] as const;
const otherRunId = (kind: (typeof otherMembers)[number]) => RunId.make(`run:${kind}`);
const memberMessageId = (runId: RunId) => MessageId.make(`message:${runId}`);
const cutContinuationId = RunId.make("run:continuation-cut");
const lateFyiId = RunId.make("run:fyi-18");
const deliveredWithLead = (continuations: ReadonlyArray<Record<string, unknown>>) => {
  const base = batchedSteerTurn();
  const others = otherMembers.map(otherRunId);
  return [
    ...base.runs.slice(0, 3),
    { ...base.runs[0]!, id: lateFyiId, ordinal: 18, userMessageId: memberMessageId(lateFyiId) },
    ...others.map((id, index) => ({
      ...base.runs[0]!,
      id,
      ordinal: 20 + index,
      inboxOnly: undefined,
      userMessageId: memberMessageId(id),
    })),
    {
      ...base.runs[3]!,
      queuedBatchMembers: undefined,
      queuedReportMessageIds: [...fyiIds, ...others].map(memberMessageId),
      status: "cancelled",
      completedAt: DateTime.makeUnsafe("2026-12-11T18:33:43.000Z"),
    },
    ...continuations.map((overrides, index) => ({
      ...base.runs[3]!,
      id: continuationId,
      ordinal: 17 + index,
      activeAttemptId: RunAttemptId.make(`attempt:continuation-${17 + index}`),
      userMessageId: MessageId.make(`message:restart-continuation-${17 + index}`),
      restartContinuationOfRunId: leadId,
      nowDelivery: undefined,
      queuedReportMessageIds: undefined,
      queuedBatchMembers: undefined,
      status: "starting",
      ...overrides,
    })),
  ] as unknown as OrchestrationV2ThreadProjection["runs"];
};

const requeueStore = (runs: OrchestrationV2ThreadProjection["runs"]) => {
  const messages = [
    ...fyiIds.map((id) => ({ id: memberMessageId(id), runId: leadId })),
    {
      id: memberMessageId(otherRunId("report")),
      runId: leadId,
      notification: { source: { kind: "reporting_thread" } },
    },
    {
      id: memberMessageId(otherRunId("completion")),
      runId: leadId,
      delegatedCompletion: { disposition: "delivered" },
    },
    { id: memberMessageId(otherRunId("agent-message")), runId: leadId },
    { id: memberMessageId(lateFyiId), runId: cutContinuationId },
  ];
  const itemTypes = new Map<string, string>(
    messages.map((message) => [
      IdAllocator.derive.userTurnItem({ messageId: message.id }),
      message.id === memberMessageId(otherRunId("agent-message")) ? "user_message" : "notification",
    ]),
  );
  return {
    getThreadRecords: () => Effect.succeed({ runs, messages, nodes: [], attempts: [] }),
    getTurnItem: ({ itemId }: { readonly itemId: string }) =>
      Effect.succeed({ id: itemId, type: itemTypes.get(itemId), runId: leadId }),
    getMessagesById: (_threadId: ThreadId, ids: ReadonlyArray<MessageId>) =>
      Effect.succeed(
        new Map(
          messages.filter(({ id }) => ids.includes(id)).map((message) => [message.id, message]),
        ),
      ),
  } as unknown as ProjectionStore.ProjectionStoreV2["Service"];
};

it.effect.each([
  ["its continuation", [{}], fyiIds],
  [
    "a continuation of a continuation a second restart cut",
    [
      { id: cutContinuationId, status: "cancelled" },
      { restartContinuationOfRunId: cutContinuationId },
    ],
    fyiIds,
  ],
  [
    "a continuation of a cut continuation that batched its own FYI",
    [
      {
        id: cutContinuationId,
        status: "cancelled",
        queuedReportMessageIds: [memberMessageId(lateFyiId)],
      },
      { restartContinuationOfRunId: cutContinuationId },
    ],
    [lateFyiId, ...fyiIds],
  ],
  ["a run that continues nothing", [{ restartContinuationOfRunId: undefined }], []],
] as const)(
  "queues the delivered FYIs again when %s starts a fresh session",
  ([_case, continuations, expected]) =>
    Effect.gen(function* () {
      const runs = deliveredWithLead(continuations);
      const events = yield* requeueContinuedBatch(
        requeueStore(runs),
        runs.at(-1)!,
        runs,
        DateTime.makeUnsafe("2026-12-11T18:34:00.000Z"),
      );
      const updates = events.flatMap((event) =>
        event.type === "run.updated" ? [event.payload] : [],
      );
      const requeued = updates.filter((run) => run.status === "queued");
      assert.deepEqual(
        requeued.map(({ id }) => id),
        expected,
      );
      // Plain queued, so the next turn carries them; nothing waits on a person to send them.
      assert.isTrue(requeued.every((run) => run.queueHeld === undefined));
      assert.isFalse(
        events.some(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.title === "Inbox delivery unconfirmed",
        ),
      );
      if (expected.length > 0)
        assert.deepEqual(
          updates.find(({ id }) => id === leadId)?.queuedReportMessageIds,
          otherMembers.map((kind) => memberMessageId(otherRunId(kind))),
        );
    }),
);
