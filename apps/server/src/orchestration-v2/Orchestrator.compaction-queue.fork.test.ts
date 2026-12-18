import { expect, it } from "@effect/vitest";
import {
  CheckpointScopeId,
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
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
const layerTest = ProviderReplayHarness.layerWithRegistry(
  { name: "compaction-queue" },
  ProviderAdapterRegistry.layerFromAdapters([adapter]),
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
  "releases a message only after successful compaction ($outcome, compacted=$compacted, beforeSend=$beforeSend, destinationChanged=$destinationChanged)",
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
      if (!beforeSend) yield* sink.write({ events: terminalEvents });
      yield* orchestrator.resumeQueuedRuns;
      // A replay after a partial send must retain the persisted prerequisite.
      yield* orchestrator.dispatch(send);
      const current = yield* orchestrator.getThreadRecords(threadId, ["runs", "messages"]);
      const next = current.runs.find((run) => run.userMessageId === messageId)!;
      expect(next.status).toBe(compacted ? "starting" : "queued");
      expect(current.messages.filter((message) => message.id === messageId)).toHaveLength(1);
      if (!compacted) {
        expect(next.afterCompactionMessageId).toBe(compactMessageId);
        yield* orchestrator.dispatch({
          type: "queued-run.start",
          threadId,
          runId: next.id,
          commandId: CommandId.make("force:start-after-compact"),
          requestedBy: "agent",
        });
        expect(
          (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs.find(
            (run) => run.id === next.id,
          )?.status,
        ).toBe("queued");
        const promotion = yield* orchestrator
          .dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make("force:steer-after-compact"),
            threadId,
            queuedRunId: next.id,
            targetRunId: compactRun.id,
            requestedBy: "agent",
          })
          .pipe(Effect.result);
        expect(promotion._tag).toBe("Failure");
        const sendNow = {
          threadId,
          commandId: CommandId.make("send-now:after-compact"),
          ...(outcome === "failed"
            ? {
                type: "queued-message.promote-to-steer" as const,
                queuedRunId: next.id,
                targetRunId: compactRun.id,
                interrupt: true as const,
              }
            : { type: "queued-run.start" as const, runId: next.id }),
        } as const;
        yield* orchestrator.dispatch(sendNow);
        yield* orchestrator.dispatch(sendNow);
        yield* orchestrator.dispatch(send);
        const sent = yield* orchestrator.getThreadRecords(threadId, ["runs", "messages"]);
        const started = sent.runs.find((run) => run.id === next.id)!;
        expect(started.status).toBe("starting");
        expect(started.afterCompactionMessageId).toBeUndefined();
        expect(started.keepFullHistory).toBe(true);
        expect(sent.messages.filter((message) => message.id === messageId)).toEqual(
          current.messages.filter((message) => message.id === messageId),
        );
        if (beforeSend && outcome === "failed") {
          yield* endCompaction(threadId, compactRun, true);
          yield* sink.write({
            events: [
              {
                id: EventId.make("event:send-now-ended"),
                type: "run.updated",
                threadId,
                runId: next.id,
                occurredAt: now,
                payload: { ...started, status: "completed", startedAt: now, completedAt: now },
              },
            ],
          });
          yield* orchestrator.resumeQueuedRuns;
          yield* orchestrator.dispatch(sendNow);
          const after = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
          expect(after.runs.filter((run) => run.userMessageId === messageId)).toMatchObject([
            { id: next.id, status: "completed" },
          ]);
        }
      }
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
      for (const id of [messageId, secondMessageId, laterMessageId]) {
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
    expect(runs.find((run) => run.userMessageId === messageId)?.queueHeld).toBe(true);
    expect(runs.find((run) => run.userMessageId === reportId)?.status).toBe("starting");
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

it.effect("an agent's send is not held behind a follow-up its failed compaction holds", () =>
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
    expect(runs.find((run) => run.userMessageId === messageId)?.queueHeld).toBe(true);
    expect(runs.find((run) => run.userMessageId === agentId)?.status).toBe("starting");
    expect(runs.find((run) => run.userMessageId === laterId)?.queueHeld).not.toBe(true);
  }).pipe(Effect.provide(layerTest)),
);
