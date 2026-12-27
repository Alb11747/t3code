import { expect, it } from "@effect/vitest";
import {
  CheckpointScopeId,
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import { withSummary, summarizedHistory } from "./CompactionSummary.fork.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import { selfSelection } from "./PendingSelection.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { queuedRunsInDeliveryOrder } from "./QueuedRunOrder.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "test" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("Queue tests must not open a provider process"),
} as ProviderAdapter.ProviderAdapter["Service"];
const otherInstance = ProviderInstanceId.make("codex-other");
const layerTest = ProviderReplayHarness.layerWithRegistry(
  { name: "compaction-queue" },
  ProviderAdapterRegistry.layerFromAdapters([adapter, { ...adapter, instanceId: otherInstance }]),
  { runEffectWorker: false },
);
const layerBatchTest = ProviderReplayHarness.layerWithRegistry(
  { name: "queued-agent-report-recovery" },
  ProviderAdapterRegistry.layerFromAdapters([
    {
      ...adapter,
      openSession: ({ providerSessionId }) =>
        Effect.fail(
          new ProviderAdapter.ProviderAdapterOpenSessionError({
            driver: adapter.driver,
            providerSessionId,
            requiresSignIn: true,
          }),
        ),
    },
  ]),
  { runEffectWorker: false },
);

it.effect("keeps FYIs in the inbox even when the queue is resumed", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:agent-inbox");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create:agent-inbox"),
      projectId: ProjectId.make("project:agent-inbox"),
      threadId,
      title: "Agent inbox",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    for (const id of ["fyi:first", "fyi:second"]) {
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(id),
        messageId: MessageId.make(id),
        threadId,
        text: "Build log saved for reference.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "mcp",
        inboxOnly: true,
      });
    }
    yield* orchestrator.resumeQueuedRuns;
    const parked = yield* orchestrator.getThreadRecords(threadId, ["runs", "messages"]);
    expect(parked.runs.map((run) => run.status)).toEqual(["queued", "queued"]);
    expect(parked.messages.every((message) => message.atToolBoundary !== true)).toBe(true);
    const legacy = parked.runs[0]!;
    yield* (yield* EventSink.EventSinkV2).write({
      events: [
        {
          id: EventId.make("fyi:legacy-turn-item"),
          type: "turn-item.updated",
          threadId,
          runId: legacy.id,
          occurredAt: legacy.requestedAt,
          payload: {
            id: TurnItemId.make("fyi:legacy-turn-item"),
            threadId,
            runId: legacy.id,
            nodeId: legacy.rootNodeId,
            providerThreadId: legacy.providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "completed",
            type: "user_message",
            messageId: legacy.userMessageId,
            inputIntent: "turn_start",
            text: "Build log saved for reference.",
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
            title: null,
            startedAt: legacy.requestedAt,
            completedAt: legacy.requestedAt,
            updatedAt: legacy.requestedAt,
          },
        },
      ],
    });
    const shell = yield* orchestrator.getThreadShell(threadId);
    expect(shell?.status).toBe("idle");
    expect(shell?.visibleItemCount).toBe(0);
    expect((yield* orchestrator.getTimelinePage(threadId, { limit: 5 })).items).toEqual([]);
    expect(shell?.agentInbox).toEqual({
      count: 2,
      oldestAt: DateTime.formatIso(parked.runs[0]!.requestedAt),
    });

    yield* orchestrator.dispatch({
      type: "queue.resume",
      commandId: CommandId.make("resume:agent-inbox"),
      threadId,
    });
    const released = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    expect(released.runs.map((run) => run.status)).toEqual(["queued", "queued"]);
    const visible = yield* orchestrator.getThreadRecords(threadId, ["runs"], {
      latestRunLimit: 1,
      inboxRuns: "hide",
    });
    expect(visible.runs).toEqual([]);
    expect(yield* orchestrator.getRunCount(threadId)).toBe(0);
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each([
  { outcome: "failed", lateArrival: false },
  { outcome: "failed", lateArrival: true },
  { outcome: "interrupted", lateArrival: true },
] as const)(
  "keeps unsent reports in queue order through startup ($outcome, late=$lateArrival)",
  ({ outcome, lateArrival }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const threadId = ThreadId.make("thread:agent-report-queue");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:agent-report-queue"),
        projectId: ProjectId.make("project:agent-report-queue"),
        threadId,
        title: "Agent report queue",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const send = (
        id: string,
        text: string,
        options: { readonly sender?: ThreadId; readonly starts?: boolean } = {},
      ) =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`dispatch:${id}`),
          messageId: MessageId.make(id),
          threadId,
          text,
          attachments: [],
          dispatchMode: { type: options.starts ? "start_immediately" : "queue_after_active" },
          ...(options.sender === undefined
            ? { createdBy: "user" as const, creationSource: "web" as const }
            : {
                createdBy: "agent" as const,
                creationSource: "mcp" as const,
                senderThreadId: options.sender,
              }),
        });
      yield* send("current-turn", "Current work", { starts: true });
      yield* send("report-first", "[from: first agent]\nFirst result.", {
        sender: ThreadId.make("thread:first-agent"),
      });
      yield* send("report-second", "[from: second agent]\nSecond result.", {
        sender: ThreadId.make("thread:second-agent"),
      });
      const sendLater = Effect.gen(function* () {
        yield* send("human-message", "Change direction.");
        yield* send("report-third", "[from: third agent]\nThird result.", {
          sender: ThreadId.make("thread:third-agent"),
        });
      });
      if (!lateArrival) yield* sendLater;
      const before = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const active = before.runs.find((run) => run.userMessageId === "current-turn")!;
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:agent-report-queue-idle"),
            type: "run.updated",
            threadId,
            runId: active.id,
            occurredAt: now,
            payload: { ...active, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });
      yield* orchestrator.resumeQueuedRuns;
      if (lateArrival) yield* sendLater;
      const current = yield* orchestrator.getThreadProjection(threadId);
      const started = current.runs.find((run) => run.status === "starting")!;
      expect(started.userMessageId).toBe("report-first");
      expect(queuedRunsInDeliveryOrder(current).map((run) => run.userMessageId)).toEqual([
        "report-second",
        "human-message",
        "report-third",
      ]);

      if (outcome === "interrupted") {
        yield* sink.write({
          events: [
            {
              id: EventId.make("report-session-opened"),
              type: "run.updated",
              threadId,
              runId: started.id,
              occurredAt: now,
              payload: { ...started, status: "running", startedAt: now },
            },
          ],
        });
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop-before-report-delivery"),
          threadId,
        });
      } else {
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        yield* worker.drain();
      }
      const failed = yield* orchestrator.getThreadProjection(threadId);
      expect(failed.runs.find((run) => run.id === started.id)).toMatchObject({
        status: outcome,
      });
      const original = before.runs.find((run) => run.userMessageId === "report-second")!;
      expect(failed.runs.find((run) => run.id === original.id)).toMatchObject({
        status: "queued",
        completedAt: null,
        ...(outcome === "interrupted" ? { queueHeld: true } : {}),
      });
      expect(failed.messages.find((message) => message.id === "report-second")?.runId).toBe(
        original.id,
      );
      expect(
        failed.visibleTurnItems.some(
          ({ item }) => item.type === "user_message" && item.messageId === "report-second",
        ),
      ).toBe(false);
      expect(queuedRunsInDeliveryOrder(failed).map((run) => run.userMessageId)).toEqual([
        "report-second",
        "human-message",
        "report-third",
      ]);
    }).pipe(Effect.provide(layerBatchTest)),
);

it.effect.each([
  { outcome: "completed", compacted: false, beforeSend: false, destinationChanged: false },
  { outcome: "completed", compacted: false, beforeSend: true, destinationChanged: false },
  { outcome: "failed", compacted: false, beforeSend: true, destinationChanged: false },
  { outcome: "interrupted", compacted: false, beforeSend: true, destinationChanged: false },
  { outcome: "completed", compacted: true, beforeSend: false, destinationChanged: false },
  { outcome: "completed", compacted: true, beforeSend: true, destinationChanged: false },
  { outcome: "completed", compacted: true, beforeSend: true, destinationChanged: true },
] as const)(
  "starts a message after its compaction, with the full history if it did nothing ($outcome, compacted=$compacted, beforeSend=$beforeSend, destinationChanged=$destinationChanged)",
  ({ outcome, compacted, beforeSend, destinationChanged }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const threadId = ThreadId.make("thread:compaction-queue");
      const compactMessageId = MessageId.make("message:compact");
      const messageId = MessageId.make("message:after-compact");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:compaction-queue"),
        threadId,
        projectId: ProjectId.make("project:compaction-queue"),
        title: "Compaction queue",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send:compact"),
        threadId,
        messageId: compactMessageId,
        text: "/compact",
        attachments: [],
        dispatchMode: { type: "defer_start" },
        createdBy: "agent",
        creationSource: "mcp",
      });
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const compactRun = runs[0]!;
      const now = yield* DateTime.now;
      const terminalEvents: ReadonlyArray<OrchestrationV2DomainEvent> = [
        {
          id: EventId.make("event:compact-ended"),
          type: "run.updated",
          threadId,
          runId: compactRun.id,
          occurredAt: now,
          payload: { ...compactRun, status: outcome, completedAt: now },
        },
        {
          id: EventId.make("event:compaction-result"),
          type: "turn-item.updated",
          threadId,
          runId: compactRun.id,
          occurredAt: now,
          payload: {
            id: TurnItemId.make("item:compaction"),
            type: "compaction",
            threadId,
            runId: compactRun.id,
            nodeId: compactRun.rootNodeId,
            providerThreadId: compactRun.providerThreadId,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            driver: adapter.driver,
            status: compacted ? "completed" : "failed",
            title: "Compaction result",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
          },
        },
      ];
      if (beforeSend) yield* sink.write({ events: terminalEvents });
      const send = {
        type: "message.dispatch" as const,
        commandId: CommandId.make("send:after-compact"),
        threadId,
        messageId,
        text: "Continue",
        attachments: [],
        afterCompactionMessageId: compactMessageId,
        dispatchMode: { type: "queue_after_active" as const },
        createdBy: "agent" as const,
        creationSource: "mcp" as const,
      };
      if (destinationChanged) {
        const current = yield* orchestrator.getThreadRecords(threadId, ["providerThreads"]);
        const destination = {
          ...current.providerThreads[0]!,
          id: ProviderThreadId.make("native:new-destination"),
        };
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:new-destination"),
              type: "provider-thread.updated",
              threadId,
              occurredAt: now,
              payload: destination,
            },
            {
              id: EventId.make("event:select-new-destination"),
              type: "thread.metadata-updated",
              threadId,
              occurredAt: now,
              payload: { ...current.thread, activeProviderThreadId: destination.id },
            },
          ],
        });
        const error = yield* Effect.flip(orchestrator.dispatch(send));
        expect(error).toBeInstanceOf(Orchestrator.OrchestratorContextPolicyRequiredError);
        expect(
          (yield* orchestrator.getThreadRecords(threadId, ["messages"])).messages.some(
            (message) => message.id === messageId,
          ),
        ).toBe(false);
        return;
      }
      yield* orchestrator.dispatch(send);
      if (compacted && !beforeSend) {
        const queued = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs.find(
          (run) => run.userMessageId === messageId,
        )!;
        const edit = {
          type: "queued-run.edit",
          threadId,
          runId: queued.id,
          text: "Continue",
          modelSelection: { ...modelSelection, model: "other-model" },
        } as const;
        yield* orchestrator.dispatch({ ...edit, commandId: CommandId.make("same-instance") });
        const changed = yield* Effect.result(
          orchestrator.dispatch({
            ...edit,
            commandId: CommandId.make("other-instance"),
            text: "Wrong conversation",
            modelSelection: {
              ...modelSelection,
              instanceId: ProviderInstanceId.make("codex-other"),
            },
          }),
        );
        expect(changed._tag).toBe("Failure");
      }
      if (!beforeSend) yield* sink.write({ events: terminalEvents });
      yield* orchestrator.resumeQueuedRuns;
      // A replay after a partial send must retain the persisted prerequisite.
      yield* orchestrator.dispatch(send);
      const current = yield* orchestrator.getThreadRecords(threadId, ["runs", "messages"]);
      const next = current.runs.find((run) => run.userMessageId === messageId)!;
      expect(next.status).toBe("starting");
      if (compacted && !beforeSend) {
        expect(next.modelSelection).toEqual({ ...modelSelection, model: "other-model" });
        expect(current.messages.find((message) => message.id === messageId)?.text).toBe("Continue");
      }
      expect(current.messages.filter((message) => message.id === messageId)).toHaveLength(1);
      // One sent after its compaction succeeded starts directly and never waits on it.
      expect(next.afterCompactionMessageId).toBe(
        compacted && !beforeSend ? compactMessageId : undefined,
      );
      expect(next.keepFullHistory === true).toBe(!compacted);
    }).pipe(Effect.provide(layerTest)),
);

const compactionPair = Effect.fn("compactionPair")(function* (threadId: ThreadId) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const compactMessageId = MessageId.make("message:compact");
  const messageId = MessageId.make("message:after-compact");
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create:compaction-pair"),
    threadId,
    projectId: ProjectId.make("project:compaction-pair"),
    title: "Compaction pair",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  for (const [id, text, afterCompactionMessageId] of [
    [compactMessageId, "/compact", undefined],
    [messageId, "Continue", compactMessageId],
  ] as const) {
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`send:${id}`),
      threadId,
      messageId: id,
      text,
      attachments: [],
      ...(afterCompactionMessageId === undefined ? {} : { afterCompactionMessageId }),
      dispatchMode: { type: afterCompactionMessageId ? "queue_after_active" : "defer_start" },
      createdBy: "agent",
      creationSource: "mcp",
    });
  }
  const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
  return { compactMessageId, messageId, compactRun: runs[0]! };
});

const endCompaction = Effect.fn("endCompaction")(function* (
  threadId: ThreadId,
  compactRun: OrchestrationV2Run,
  compacted: boolean,
  commandId?: CommandId,
) {
  const sink = yield* EventSink.EventSinkV2;
  const now = yield* DateTime.now;
  yield* sink.write({
    ...(commandId === undefined ? {} : { commandId }),
    events: [
      {
        id: EventId.make(`event:compact-ended:${compactRun.id}`),
        type: "run.updated",
        threadId,
        runId: compactRun.id,
        occurredAt: now,
        payload: {
          ...compactRun,
          status: compacted ? "completed" : "failed",
          completedAt: now,
        },
      },
      {
        id: EventId.make(`event:compaction-result:${compactRun.id}`),
        type: "turn-item.updated",
        threadId,
        runId: compactRun.id,
        occurredAt: now,
        payload: {
          id: TurnItemId.make(`item:compaction:${compactRun.id}`),
          type: "compaction",
          threadId,
          runId: compactRun.id,
          nodeId: compactRun.rootNodeId,
          providerThreadId: compactRun.providerThreadId,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          driver: adapter.driver,
          status: compacted ? "completed" : "failed",
          title: "Compaction result",
          startedAt: now,
          completedAt: now,
          updatedAt: now,
        },
      },
    ],
  });
});

it.effect(
  "keeps a private summary only for eligible main conversation runs after /clear and rollback",
  () =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("thread:summary");
      const { compactRun } = yield* compactionPair(threadId);
      const store = yield* ProjectionStoreV2;
      const now = yield* DateTime.now;
      const providerThreadId = compactRun.providerThreadId!;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("summary:adopt"),
            type: "turn-item.updated",
            threadId,
            runId: compactRun.id,
            occurredAt: now,
            payload: withSummary(
              {
                id: TurnItemId.make("item:adopted"),
                type: "compaction" as const,
                threadId,
                runId: compactRun.id,
                nodeId: compactRun.rootNodeId,
                providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 4,
                driver: ProviderDriverKind.make("claudeAgent"),
                status: "completed" as const,
                title: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
              },
              "private summary",
              0,
              compactRun.id,
            ),
          },
        ],
      });
      const read = (runIds = [compactRun.id], excludeSideSessions: ProviderThreadId[] = []) =>
        store
          .getProviderSwitchHistory(threadId, runIds, { excludeSideSessions })
          .pipe(Effect.map((items) => summarizedHistory(items, "full_thread_summary")));
      expect((yield* read())?.first.text).toContain("private summary");
      expect(yield* read([compactRun.id], [providerThreadId])).toBeUndefined();
      // /clear narrows the run list before reading history.
      expect(yield* read([])).toBeUndefined();
      yield* store.apply({
        id: EventId.make("summary:rollback"),
        type: "run.updated",
        threadId,
        occurredAt: now,
        payload: { ...compactRun, status: "rolled_back", completedAt: now },
      });
      expect(yield* read()).toBeUndefined();
    }).pipe(Effect.provide(layerTest)),
);

it.effect("uses a successful compaction on the old provider before a self-switch", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:compaction-switch");
    const { messageId, compactRun } = yield* compactionPair(threadId);
    const commandId = CommandId.make("command:pending-switch");
    const target = { instanceId: otherInstance, model: "test" };
    yield* orchestrator
      .dispatch({
        type: "provider.switch",
        commandId,
        threadId,
        modelSelection: target,
      })
      .pipe(Effect.provideService(selfSelection, { threadId, commandId }));
    expect((yield* orchestrator.getThreadProjection(threadId)).thread.modelSelection).toEqual(
      modelSelection,
    );
    yield* endCompaction(threadId, compactRun, true);
    yield* orchestrator.resumeQueue(threadId);
    const after = yield* orchestrator.getThreadProjection(threadId);
    expect(after.thread.modelSelection).toEqual(target);
    const continuation = after.runs.find((run) => run.userMessageId === messageId)!;
    expect(continuation.afterCompactionMessageId).toBeUndefined();
    expect(continuation.modelSelection).toEqual(target);
    expect(continuation.status).toBe("starting");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("preserves Auto while compaction's checkpoint is being captured", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const threadId = ThreadId.make("thread:compaction-capture");
    const { messageId, compactRun, compactMessageId } = yield* compactionPair(threadId);
    const commandId = CommandId.make("command:runtime-reconcile:compaction-capture");
    yield* sink.writeWithEffects({
      commandId,
      events: [],
      effects: [
        {
          id: `effect:checkpoint.capture:${compactRun.id}`,
          commandId,
          threadId,
          request: {
            type: "checkpoint.capture",
            runId: compactRun.id,
            scopeId: CheckpointScopeId.make("scope:compaction-capture"),
          },
        },
      ],
    });
    yield* endCompaction(threadId, compactRun, true, commandId);
    const autoId = MessageId.make("message:auto-during-capture");
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:auto-during-capture"),
      threadId,
      messageId: autoId,
      text: "Steer once the continuation starts",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      deliveryIntent: "auto",
      createdBy: "user",
      creationSource: "web",
    });
    const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    expect(runs.find((run) => run.userMessageId === messageId)?.status).toBe("queued");
    expect(runs.find((run) => run.userMessageId === autoId)).toMatchObject({
      status: "queued",
      deliveryIntent: "auto",
      steerAfterCompactionMessageId: compactMessageId,
    });
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["child report", "scheduled prompt", "auto send"] as const)(
  "runs a compaction's message before a %s",
  (arrival) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const threadId = ThreadId.make("thread:compaction-order");
      const { messageId, compactRun } = yield* compactionPair(threadId);
      const otherMessageId = MessageId.make("message:other");
      if (arrival === "child report") {
        const now = yield* DateTime.now;
        const taskIds = [NodeId.make("task:child")];
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:child-delivery"),
              type: "run.updated",
              threadId,
              runId: compactRun.id,
              occurredAt: now,
              payload: {
                ...compactRun,
                delegatedCompletion: {
                  disposition: "open",
                  nextGeneration: 2,
                  delivery: { generation: 1, messageId: otherMessageId, taskIds },
                },
              },
            },
          ],
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:child-report"),
          threadId,
          messageId: otherMessageId,
          text: "Delegated task completed",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          delegatedCompletion: { parentRunId: compactRun.id, generation: 1, taskIds },
          createdBy: "agent",
          creationSource: "server",
        });
      }
      const ended = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs[0]!;
      // The run-end reactor skips reconcile writes, so the prompt below lands before it starts
      // the next run, as a send racing that reactor can.
      yield* endCompaction(
        threadId,
        ended,
        true,
        arrival === "child report"
          ? undefined
          : CommandId.make("command:runtime-reconcile:compaction-ended"),
      );
      if (arrival !== "child report") {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:scheduled"),
          threadId,
          messageId: otherMessageId,
          text: "Check the results",
          attachments: [],
          ...(arrival === "scheduled prompt"
            ? { scheduledTaskId: ScheduledTaskId.make("task:scheduled") }
            : { deliveryIntent: "auto" as const }),
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
      }
      yield* orchestrator.resumeQueuedRuns;
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const statusOf = (id: MessageId) => runs.find((run) => run.userMessageId === id)?.status;
      expect(statusOf(messageId)).toBe("starting");
      expect(statusOf(otherMessageId)).toBe("queued");
      expect(runs.find((run) => run.userMessageId === otherMessageId)?.deliveryIntent).toBe(
        arrival === "auto send" ? "auto" : undefined,
      );
    }).pipe(Effect.provide(layerTest)),
);

const sendFromWeb = (
  threadId: ThreadId,
  messageId: MessageId,
  text: string,
  options: {
    readonly compactFirst?: true;
    readonly afterCompactionMessageId?: MessageId;
    readonly scheduledTaskId?: ScheduledTaskId;
  } = {},
) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (orchestrator) =>
    orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`send:${messageId}`),
      threadId,
      messageId,
      text,
      attachments: [],
      ...options,
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    }),
  );

const holdRuns = Effect.fn("holdRuns")(function* (
  threadId: ThreadId,
  runs: ReadonlyArray<OrchestrationV2Run>,
) {
  const sink = yield* EventSink.EventSinkV2;
  yield* sink.write({
    commandId: CommandId.make("command:runtime-reconcile:hold"),
    events: runs.map((run) => ({
      id: EventId.make(`event:hold:${run.id}`),
      type: "run.updated" as const,
      threadId,
      runId: run.id,
      occurredAt: run.requestedAt,
      payload: { ...run, status: "queued" as const, queueHeld: true },
    })),
  });
});

it.effect.each([true, false])(
  "a user's /compact joins a pending compaction and takes over a failed one's messages (succeeds: %s)",
  (compacted) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = ThreadId.make("thread:compaction-join");
      const { compactMessageId, messageId, compactRun } = yield* compactionPair(threadId);
      const secondMessageId = MessageId.make("message:second-after-compact");
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send:second-after-compact"),
        threadId,
        messageId: secondMessageId,
        text: "And then",
        attachments: [],
        afterCompactionMessageId: compactMessageId,
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "mcp",
      });
      if (!compacted) {
        yield* endCompaction(threadId, compactRun, false);
        yield* orchestrator.resumeQueuedRuns;
      }
      const userCompactId = MessageId.make("message:user-compact");
      const laterMessageId = MessageId.make("message:user-after-compact");
      yield* sendFromWeb(threadId, userCompactId, "/compact");
      yield* sendFromWeb(threadId, laterMessageId, "And this", { compactFirst: true });
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const runOf = (id: MessageId) => runs.find((run) => run.userMessageId === id);
      // One compaction stays ahead of every message: the pending one, or the user's retry.
      const compaction = compacted ? compactMessageId : userCompactId;
      expect(runOf(userCompactId) !== undefined).toBe(!compacted);
      expect(runOf(MessageId.make(`${laterMessageId}:compact`))).toBeUndefined();
      // The first message of a failed compaction is already on its way.
      if (!compacted) expect(runOf(messageId)?.status).toBe("starting");
      for (const id of [...(compacted ? [messageId] : []), secondMessageId, laterMessageId]) {
        expect(runOf(id)).toMatchObject({ status: "queued", afterCompactionMessageId: compaction });
        expect(runOf(id)?.queueHeld).not.toBe(true);
      }
    }).pipe(Effect.provide(layerTest)),
);

it.effect("compact and send commits its compaction and message in one command", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:compact-first");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create:compact-first"),
      threadId,
      projectId: ProjectId.make("project:compact-first"),
      title: "Compact first",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const messageId = MessageId.make("message:compact-first");
    const sent = yield* sendFromWeb(threadId, messageId, "Continue", { compactFirst: true });
    const compactionMessageId = MessageId.make(`${messageId}:compact`);
    const { runs, messages } = yield* orchestrator.getThreadRecords(threadId, ["runs", "messages"]);
    expect(messages.find((message) => message.id === compactionMessageId)?.text).toBe("/compact");
    expect(runs.find((run) => run.userMessageId === compactionMessageId)?.status).toBe("starting");
    expect(runs.find((run) => run.userMessageId === messageId)).toMatchObject({
      status: "queued",
      afterCompactionMessageId: compactionMessageId,
    });
    expect(sent.storedEvents.filter(({ event }) => event.type === "run.created")).toHaveLength(2);
    // An agent can't move the message ahead of a compaction that can still succeed.
    const promotion = yield* orchestrator
      .dispatch({
        type: "queued-message.promote-to-steer",
        commandId: CommandId.make("promote:compact-first"),
        threadId,
        queuedRunId: runs.find((run) => run.userMessageId === messageId)!.id,
        targetRunId: runs.find((run) => run.userMessageId === compactionMessageId)!.id,
        requestedBy: "agent",
      })
      .pipe(Effect.result);
    expect(promotion._tag).toBe("Failure");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a message can join a turn that started after its compaction and another turn", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const threadId = ThreadId.make("thread:join-after-compaction");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create:join-after-compaction"),
      threadId,
      projectId: ProjectId.make("project:join-after-compaction"),
      title: "Join after compaction",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const runOf = (id: MessageId) =>
      Effect.map(orchestrator.getThreadRecords(threadId, ["runs"]), ({ runs }) =>
        runs.find((run) => run.userMessageId === id)!,
      );
    const complete = Effect.fnUntraced(function* (id: MessageId) {
      const run = yield* runOf(id);
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: EventId.make(`event:completed:${id}`),
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });
      yield* orchestrator.resumeQueuedRuns;
    });
    const earlier = MessageId.make("message:earlier");
    const compact = MessageId.make("message:compact");
    const first = MessageId.make("message:first");
    const second = MessageId.make("message:second");
    const third = MessageId.make("message:third");
    yield* sendFromWeb(threadId, earlier, "Hello");
    yield* complete(earlier);
    yield* sendFromWeb(threadId, compact, "/compact");
    for (const id of [first, second, third])
      yield* sendFromWeb(threadId, id, "Continue", { afterCompactionMessageId: compact });
    yield* endCompaction(threadId, yield* runOf(compact), true);
    yield* orchestrator.resumeQueuedRuns;
    yield* complete(first);
    const target = yield* runOf(second);
    expect(target.status).toBe("starting");
    yield* orchestrator.dispatch({
      type: "queued-message.promote-to-steer",
      commandId: CommandId.make("promote:join-after-compaction"),
      threadId,
      queuedRunId: (yield* runOf(third)).id,
      targetRunId: target.id,
      requestedBy: "agent",
    });
    expect((yield* runOf(third)).steerWhenReadyRunId).toBe(target.id);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("two messages behind a compaction that did nothing go out one after the other", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const threadId = ThreadId.make("thread:two-uncompacted");
    const { compactMessageId, compactRun, messageId } = yield* compactionPair(threadId);
    const secondId = MessageId.make("message:second-uncompacted");
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:second-uncompacted"),
      threadId,
      messageId: secondId,
      text: "And then",
      attachments: [],
      afterCompactionMessageId: compactMessageId,
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    // Claude can finish the run although nothing was compacted.
    yield* endCompaction(
      threadId,
      compactRun,
      false,
      CommandId.make("command:runtime-reconcile:a"),
    );
    const now = yield* DateTime.now;
    yield* sink.write({
      commandId: CommandId.make("command:runtime-reconcile:b"),
      events: [
        {
          id: EventId.make("event:two-uncompacted-completed"),
          type: "run.updated",
          threadId,
          runId: compactRun.id,
          occurredAt: now,
          payload: { ...compactRun, status: "completed", completedAt: now },
        },
      ],
    });
    yield* orchestrator.resumeQueuedRuns;
    const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    const both = runs.filter((run) => [messageId, secondId].includes(run.userMessageId));
    expect(both.map((run) => run.status).sort()).toEqual(["queued", "starting"]);
    expect(both.some((run) => run.queueHeld === true)).toBe(false);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a compaction that finished without compacting does not stall the queue", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const threadId = ThreadId.make("thread:compaction-item-failed");
    const { compactRun, messageId } = yield* compactionPair(threadId);
    const reportId = MessageId.make("message:report");
    const taskIds = [NodeId.make("task:child")];
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:delivery"),
          type: "run.updated",
          threadId,
          runId: compactRun.id,
          occurredAt: yield* DateTime.now,
          payload: {
            ...compactRun,
            delegatedCompletion: {
              disposition: "open",
              nextGeneration: 2,
              delivery: { generation: 1, messageId: reportId, taskIds },
            },
          },
        },
      ],
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:report"),
      threadId,
      messageId: reportId,
      text: "Delegated task completed",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      delegatedCompletion: { parentRunId: compactRun.id, generation: 1, taskIds },
      createdBy: "agent",
      creationSource: "server",
    });
    const current = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs.find(
      (run) => run.id === compactRun.id,
    )!;
    // Claude can finish a /compact run successfully while its compaction item failed.
    // Reconcile writes skip the run-end reactor, so the queue starts only once both have landed.
    yield* endCompaction(threadId, current, false, CommandId.make("command:runtime-reconcile:a"));
    const now = yield* DateTime.now;
    yield* sink.write({
      commandId: CommandId.make("command:runtime-reconcile:b"),
      events: [
        {
          id: EventId.make("event:compact-run-completed"),
          type: "run.updated",
          threadId,
          runId: compactRun.id,
          occurredAt: now,
          payload: { ...current, status: "completed", completedAt: now },
        },
      ],
    });
    yield* orchestrator.resumeQueuedRuns;
    const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    const message = runs.find((run) => run.userMessageId === messageId);
    expect(message?.queueHeld).not.toBe(true);
    // Both go out, one after the other.
    expect(
      [message, runs.find((run) => run.userMessageId === reportId)]
        .map((run) => run?.status)
        .sort(),
    ).toEqual(["queued", "starting"]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a restart's compaction and message run ahead of a queue held by Stop", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:restart-compact-held");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create:restart-compact-held"),
      threadId,
      projectId: ProjectId.make("project:restart-compact-held"),
      title: "Restart past a held queue",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const heldId = MessageId.make("message:held");
    yield* sendFromWeb(threadId, MessageId.make("message:stopped"), "Work");
    // The user's own compaction pair is held too; the restart must not join it.
    yield* sendFromWeb(threadId, heldId, "Then this", { compactFirst: true });
    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop:restart-compact-held"),
      threadId,
    });
    const messageId = MessageId.make("message:restart");
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:restart"),
      threadId,
      messageId,
      text: "Resume",
      attachments: [],
      compactFirst: true,
      deliveryIntent: "restart",
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    const runOf = (runs: ReadonlyArray<OrchestrationV2Run>, id: MessageId) =>
      runs.find((run) => run.userMessageId === id);
    const compactionId = MessageId.make(`${messageId}:compact`);
    const { runs: sent } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    expect(runOf(sent, heldId)).toMatchObject({ status: "queued", queueHeld: true });
    expect(runOf(sent, MessageId.make(`${heldId}:compact`))).toMatchObject({
      status: "queued",
      queueHeld: true,
    });
    expect(runOf(sent, compactionId)?.status).toBe("starting");
    expect(runOf(sent, messageId)?.queueHeld).not.toBe(true);
    yield* endCompaction(threadId, runOf(sent, compactionId)!, true);
    yield* orchestrator.resumeQueuedRuns;
    const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    expect(runOf(runs, messageId)?.status).toBe("starting");
    expect(runOf(runs, heldId)).toMatchObject({ status: "queued", queueHeld: true });
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a client send that resumes a held queue stays behind a compaction's message", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:held-follow-up");
    const { compactRun, messageId } = yield* compactionPair(threadId);
    const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    yield* holdRuns(
      threadId,
      runs.filter((run) => run.userMessageId === messageId),
    );
    yield* endCompaction(
      threadId,
      compactRun,
      true,
      CommandId.make("command:runtime-reconcile:compaction-ended"),
    );
    const laterId = MessageId.make("message:later");
    yield* sendFromWeb(threadId, laterId, "New user message");
    yield* orchestrator.resumeQueuedRuns;
    const current = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs;
    expect(current.find((run) => run.userMessageId === messageId)?.status).toBe("starting");
    expect(current.find((run) => run.userMessageId === laterId)?.status).toBe("queued");
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each([
  { sender: "user", scheduled: false },
  // A scheduled task's /compact is its own turn, so a stopped queue stays stopped.
  { sender: "scheduled task", scheduled: true },
])("a $sender's /compact behind a held compaction", ({ scheduled }) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:join-held");
    const { compactMessageId } = yield* compactionPair(threadId);
    yield* holdRuns(threadId, (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs);
    yield* sendFromWeb(
      threadId,
      MessageId.make("message:user-compact"),
      "/compact",
      scheduled ? { scheduledTaskId: ScheduledTaskId.make("task:scheduled") } : {},
    );
    const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    expect(runs).toHaveLength(scheduled ? 3 : 2);
    const held = runs.find((run) => run.userMessageId === compactMessageId);
    if (scheduled) expect(held).toMatchObject({ status: "queued", queueHeld: true });
    else expect(held?.status).not.toBe("queued");
  }).pipe(Effect.provide(layerTest)),
);

const restartCutQueue = Effect.fn("restartCutQueue")(function* (
  threadId: ThreadId,
  cut: (run: OrchestrationV2Run) => OrchestrationV2Run,
  continuing: boolean,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const sink = yield* EventSink.EventSinkV2;
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make(`create:${threadId}`),
    threadId,
    projectId: ProjectId.make("project:restart-queue"),
    title: "Restart queue",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  const cutId = MessageId.make(`${threadId}:cut`);
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make(`send:${cutId}`),
    threadId,
    messageId: cutId,
    text: "Work the restart cut",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "user",
    creationSource: "web",
  });
  const queuedId = MessageId.make(`${threadId}:queued`);
  yield* sendFromWeb(threadId, queuedId, "Sent before the restart");
  const run = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs.find(
    (candidate) => candidate.userMessageId === cutId,
  )!;
  const now = yield* DateTime.now;
  // Recovery's own writes skip the run-end reactor, as a crash would leave them.
  const commandId = CommandId.make(`command:runtime-reconcile:${threadId}`);
  yield* sink.writeWithEffects({
    commandId,
    events: [
      {
        id: EventId.make(`${threadId}:cut-ended`),
        type: "run.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: cut({ ...run, startedAt: now, completedAt: now }),
      },
    ],
    effects: continuing
      ? [
          {
            id: `effect:restart-continuation:${run.id}`,
            commandId,
            threadId,
            request: {
              type: "provider-runtime.continue",
              sourceRunId: run.id,
              processLossCount: 1,
            },
          },
        ]
      : [],
  });
  const queuedRun = Effect.map(orchestrator.getThreadRecords(threadId, ["runs"]), ({ runs }) =>
    runs.find((candidate) => candidate.userMessageId === queuedId)!,
  );
  return { queuedRun };
});

it.effect.each(["none", "pending", "claimed"] as const)(
  "startup resumes a queue that recovery left unheld unless a restart continuation is open (%s)",
  (continuation) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const threadId = ThreadId.make(`thread:restart-queue-${continuation}`);
      const { queuedRun } = yield* restartCutQueue(
        threadId,
        (run) => ({ ...run, status: "interrupted" }),
        continuation !== "none",
      );
      // The worker has claimed the continuation but not yet admitted its run.
      for (let claims = 0; continuation === "claimed" && claims < 10; claims++) {
        const claimed = yield* outbox.claimNext({ workerId: "test-worker" });
        if (Option.isNone(claimed) || claimed.value.request.type === "provider-runtime.continue")
          break;
        // Earlier effects on the thread run first; settle them so the continuation is next.
        yield* outbox.succeed({ effectId: claimed.value.id, workerId: "test-worker" });
      }
      const cut = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs[0]!;
      expect(
        Option.map(
          yield* outbox.get(`effect:restart-continuation:${cut.id}`),
          (effect) => effect.status,
        ),
      ).toEqual(
        continuation === "none"
          ? Option.none()
          : Option.some(continuation === "pending" ? "pending" : "running"),
      );
      yield* orchestrator.resumeQueuedRuns;
      expect((yield* queuedRun).status).toBe(continuation === "none" ? "starting" : "queued");
    }).pipe(Effect.provide(layerTest)),
);

it.effect("startup holds a queue behind a run whose worktree setup failed before the restart", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const { queuedRun } = yield* restartCutQueue(
      ThreadId.make("thread:restart-queue-worktree"),
      (run) => ({
        ...run,
        status: "failed",
        startedAt: null,
        workspacePreparation: { type: "worktree", baseRef: "main", startFromOrigin: false },
      }),
      false,
    );
    yield* orchestrator.resumeQueuedRuns;
    expect(yield* queuedRun).toMatchObject({ status: "queued", queueHeld: true });
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a restart continuation that declines starts the queue behind it", () =>
  Effect.gen(function* () {
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const { queuedRun } = yield* restartCutQueue(
      ThreadId.make("thread:restart-queue-declined"),
      (run) => ({ ...run, status: "interrupted" }),
      true,
    );
    // This harness has continuing after an update turned off, so the continuation declines.
    yield* worker.drain();
    expect((yield* queuedRun).status).not.toBe("queued");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("an agent's send is not held behind a follow-up whose compaction failed", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:agent-after-failed-compaction");
    const { messageId, compactRun } = yield* compactionPair(threadId);
    yield* endCompaction(threadId, compactRun, false);
    yield* orchestrator.resumeQueuedRuns;
    const agentId = MessageId.make("message:agent-after-failed-compaction");
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:agent-after-failed-compaction"),
      threadId,
      messageId: agentId,
      text: "Agent update",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      deliveryIntent: "auto",
      createdBy: "agent",
      creationSource: "mcp",
    });
    // A send queued behind the agent's run does not inherit that hold either.
    const laterId = MessageId.make("message:agent-behind-active");
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:agent-behind-active"),
      threadId,
      messageId: laterId,
      text: "Later agent update",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    expect(runs.find((run) => run.userMessageId === messageId)?.status).toBe("starting");
    expect(runs.find((run) => run.userMessageId === agentId)?.queueHeld).not.toBe(true);
    expect(runs.find((run) => run.userMessageId === laterId)?.queueHeld).not.toBe(true);
  }).pipe(Effect.provide(layerTest)),
);

const senderId = ThreadId.make("thread:compaction-sender");

/** A thread whose agent asked another for "compact, then this message". */
const compactionFromAgent = Effect.fn("compactionFromAgent")(function* (threadId: ThreadId) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  for (const id of [senderId, threadId]) {
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${id}`),
      threadId: id,
      projectId: ProjectId.make("project:uncompacted"),
      title: id,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
  }
  const messageId = MessageId.make("message:from-agent");
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("send:from-agent"),
    threadId,
    messageId,
    text: "Continue",
    attachments: [],
    compactFirst: true,
    senderThreadId: senderId,
    dispatchMode: { type: "queue_after_active" },
    createdBy: "agent",
    creationSource: "mcp",
  });
  const compactRun = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs.find(
    (run) => run.userMessageId === `${messageId}:compact`,
  )!;
  const waiting = Effect.map(orchestrator.getThreadRecords(threadId, ["runs"]), ({ runs }) =>
    runs.find((run) => run.userMessageId === messageId)!,
  );
  const notice = orchestrator.streamDomainEventsFrom(0).pipe(
    Stream.filter(
      (event) =>
        event.type === "run.created" &&
        event.threadId === senderId &&
        event.payload.userMessageId.startsWith("message:uncompacted:"),
    ),
    Stream.take(1),
    Stream.runDrain,
  );
  const notices = Effect.map(
    orchestrator.getThreadRecords(senderId, ["runs", "messages"]),
    ({ runs, messages }) =>
      runs
        .filter((run) => run.userMessageId.startsWith("message:uncompacted:"))
        .map((run) => ({
          passive: run.inboxOnly === true,
          text: messages.find((message) => message.id === run.userMessageId)?.text ?? "",
        })),
  );
  const shown = Effect.map(orchestrator.getThreadProjection(threadId), ({ turnItems }) =>
    turnItems.flatMap((item) => (item.type === "system_notice" ? [item.title] : [])),
  );
  return { compactRun, messageId, notice, notices, shown, waiting };
});

it.effect.each(["failed", "cut off by a restart"] as const)(
  "a message goes out, and its sender hears it once, when its compaction is %s",
  (end) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const threadId = ThreadId.make("thread:uncompacted");
      const { compactRun, notice, notices, shown, waiting } = yield* compactionFromAgent(threadId);
      if (end === "failed") {
        yield* endCompaction(threadId, compactRun, false);
      } else {
        const now = yield* DateTime.now;
        yield* sink.write({
          commandId: CommandId.make("command:runtime-reconcile:compaction"),
          events: [
            {
              id: EventId.make("event:compaction-cut"),
              type: "run.updated",
              threadId,
              runId: compactRun.id,
              occurredAt: now,
              payload: { ...compactRun, status: "cancelled", startedAt: now, completedAt: now },
            },
          ],
        });
      }
      yield* orchestrator.resumeQueuedRuns;
      yield* notice;
      yield* orchestrator.resumeQueuedRuns;
      expect(yield* waiting).toMatchObject({ status: "starting", keepFullHistory: true });
      expect((yield* waiting).afterCompactionMessageId).toBeUndefined();
      expect(yield* shown).toEqual(["Message sent without compaction"]);
      const [told, ...more] = yield* notices;
      expect(more).toEqual([]);
      expect(told?.passive).toBe(true);
      expect(told?.text).toContain("goes out with the thread's full history");
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["interrupted", "failed"] as const)(
  "a message Stop holds waits until the queue resumes, and says so (compaction %s)",
  (end) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const threadId = ThreadId.make("thread:compaction-stopped");
      const { compactRun, notice, notices, shown, waiting } = yield* compactionFromAgent(threadId);
      yield* holdRuns(threadId, [yield* waiting]);
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:compaction-stopped"),
            type: "run.updated",
            threadId,
            runId: compactRun.id,
            occurredAt: now,
            payload: { ...compactRun, status: end, startedAt: now, completedAt: now },
          },
        ],
      });
      yield* notice;
      expect(yield* waiting).toMatchObject({ status: "queued", queueHeld: true });
      expect(yield* shown).toEqual(["Message still waiting"]);
      expect((yield* notices).map(({ passive }) => passive)).toEqual([false]);
      yield* orchestrator.dispatch({
        type: "queue.resume",
        commandId: CommandId.make("resume:compaction-stopped"),
        threadId,
      });
      expect((yield* waiting).status).toBe("starting");
      expect(yield* shown).toEqual(["Message sent without compaction"]);
      expect(yield* notices).toHaveLength(1);
    }).pipe(Effect.provide(layerTest)),
);
