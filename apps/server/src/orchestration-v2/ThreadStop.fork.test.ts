import { queuedRunsInDeliveryOrder } from "./QueuedRunOrder.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ScheduledTaskId,
  EventId,
  MessageId,
  ProjectId,
  ProviderTurnId,
  RunAttemptId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";

import * as Orchestrator from "./Orchestrator.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import { verifyKeepWarmCompaction } from "./ThreadStop.keepWarm.fork.testkit.ts";
import {
  layerTest,
  createWatchingThread,
  send,
  delegate,
  threadState,
} from "./ThreadStop.fork.testkit.ts";

it.effect("keep-warm compaction preserves a running child and its completion delivery", () =>
  Effect.gen(function* () {
    const parentThreadId = ThreadId.make("thread:keep-warm-parent");
    yield* createWatchingThread(parentThreadId, 1);
    yield* send(parentThreadId, "work", "start_immediately");
    const childThreadId = yield* delegate(parentThreadId, "keep working during compaction");
    yield* verifyKeepWarmCompaction(parentThreadId, childThreadId);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("exact cancellation refuses a pending restart with a superseded live turn", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:pending-restart");
    yield* createWatchingThread(threadId, 1);
    yield* send(threadId, "active", "start_immediately");
    const projection = yield* orchestrator.getThreadProjection(threadId);
    const run = projection.runs[0]!;
    const attempt = projection.attempts[0]!;
    const activeAttemptId = RunAttemptId.make("replacement");
    const occurredAt = yield* DateTime.now;
    const event = { threadId, runId: run.id, occurredAt };
    yield* (yield* EventSink.EventSinkV2).write({
      events: [
        {
          ...event,
          id: EventId.make("live-turn"),
          type: "provider-turn.updated",
          payload: {
            id: ProviderTurnId.make("live-turn"),
            providerThreadId: run.providerThreadId!,
            nodeId: run.rootNodeId!,
            runAttemptId: attempt.id,
            nativeTurnRef: null,
            ordinal: 1,
            status: "running",
            startedAt: occurredAt,
            completedAt: null,
          },
        },
        {
          ...event,
          id: EventId.make("replacement-attempt"),
          type: "run-attempt.updated",
          payload: { ...attempt, id: activeAttemptId, attemptOrdinal: 2 },
        },
        {
          ...event,
          id: EventId.make("pending-restart"),
          type: "run.updated",
          payload: { ...run, activeAttemptId },
        },
      ],
    });
    const commandId = CommandId.make("exact-pending-restart");
    const refused = yield* orchestrator
      .dispatch({
        type: "run.interrupt",
        commandId,
        threadId,
        runId: run.id,
        preserveDelegatedTasks: true,
        exactRun: true,
      })
      .pipe(Effect.flip);
    assert.match(
      String(refused._tag === "OrchestratorDispatchError" && refused.cause),
      /pending restart/,
    );
    assert.isEmpty(yield* (yield* EffectOutbox.EffectOutboxV2).listByCommandId(commandId));
    assert.equal((yield* orchestrator.getThreadProjection(threadId)).runs[0]?.status, run.status);
  }).pipe(Effect.provide(layerTest)),
);

// Fork: an account move stops a held request only while its compaction starts next.
it.effect("a conditional interrupt stops the run only when the named message starts next", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make("thread:stop-if-next");
    yield* createWatchingThread(threadId, 6);
    yield* send(threadId, "active", "start_immediately");
    yield* send(threadId, "first", "queue_after_active");
    yield* send(threadId, "second", "queue_after_active");
    const active = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
    const interrupt = (next: string) =>
      orchestrator.dispatch({
        type: "run.interrupt",
        commandId: CommandId.make(`stop-if-next:${next}`),
        threadId,
        runId: active.id,
        onlyIfNextMessageId: MessageId.make(`message:${threadId}:${next}`),
      });
    const refused = yield* interrupt("second").pipe(Effect.flip);
    assert.equal(refused._tag, "OrchestratorDispatchError");
    assert.notEqual((yield* threadState(threadId)).runs[0], "interrupted");
    yield* interrupt("first");
    assert.equal((yield* threadState(threadId)).runs[0], "interrupted");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("after Stop, an agent's restart compacts and sends ahead of the held queue", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const agentSend = (
      threadId: ThreadId,
      text: string,
      mode: "auto" | "restart",
      contextPolicy: "compact" | "keep",
    ) =>
      threads.sendToThread({
        projectId: ProjectId.make("project:thread-stop"),
        commandId: CommandId.make(`agent-send:${threadId}:${text}`),
        threadId,
        messageId: MessageId.make(`message:${threadId}:${text}`),
        text,
        attachments: [],
        mode,
        contextPolicy,
        createdBy: "agent",
        creationSource: "mcp",
      });
    const stopped = (threadId: ThreadId, number: number) =>
      Effect.gen(function* () {
        yield* createWatchingThread(threadId, number);
        yield* send(threadId, "active", "start_immediately");
        yield* send(threadId, "queued before the stop", "queue_after_active");
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make(`stop:${threadId}`),
          threadId,
        });
        assert.deepEqual((yield* threadState(threadId)).runs, ["interrupted", "queued:held"]);
      });

    const compactThreadId = ThreadId.make("thread:stop-compact");
    yield* stopped(compactThreadId, 8);
    // The held queue never empties by itself, so waiting for idle is no answer.
    const queued = yield* Effect.flip(agentSend(compactThreadId, "nudge", "auto", "compact"));
    assert.equal(queued._tag, "ThreadManagementContextPolicyError");
    assert.include(queued.message, 'mode:"restart"');
    yield* agentSend(compactThreadId, "resume", "restart", "compact");
    const compacted = yield* orchestrator.getThreadProjection(compactThreadId);
    assert.deepEqual((yield* threadState(compactThreadId)).runs, [
      "interrupted",
      "queued:held",
      "starting",
      "queued",
    ]);
    const [compaction, resume] = compacted.runs.slice(-2);
    assert.equal(
      compacted.messages.find((message) => message.id === compaction!.userMessageId)?.text,
      "/compact",
    );
    assert.equal(resume!.afterCompactionMessageId, compaction!.userMessageId);

    // keep must not turn an explicit restart into a send that waits behind the held queue.
    const keepThreadId = ThreadId.make("thread:stop-keep");
    yield* stopped(keepThreadId, 9);
    yield* agentSend(keepThreadId, "resume", "restart", "keep");
    assert.deepEqual((yield* threadState(keepThreadId)).runs, [
      "interrupted",
      "queued:held",
      "starting",
    ]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a run ending after Stop releases no agent message while the user's is held", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const sink = yield* EventSink.EventSinkV2;
    const threadId = ThreadId.make("thread:stop-release-order");
    const agentSend = (text: string, mode: "queue" | "restart") =>
      threads.sendToThread({
        projectId: ProjectId.make("project:thread-stop"),
        commandId: CommandId.make(`agent-send:${text}`),
        threadId,
        messageId: MessageId.make(`message:${threadId}:${text}`),
        text,
        attachments: [],
        mode,
        createdBy: "agent",
        creationSource: "mcp",
      });
    yield* createWatchingThread(threadId, 7);
    yield* send(threadId, "active", "start_immediately");
    const serverMessageId = MessageId.make(`message:${threadId}:server`);
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("server-send:stop-release-order"),
      threadId,
      messageId: serverMessageId,
      text: "Server notice",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "server",
    });
    const ahead = yield* agentSend("agent ahead", "queue");
    yield* send(threadId, "user held", "queue_after_active");
    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop-release-order"),
      threadId,
    });
    const behind = yield* agentSend("agent behind", "queue");
    yield* agentSend("agent restart", "restart");
    const restart = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
    const serverStarted = yield* sink.stream({ threadId, eventType: "run.updated" }).pipe(
      Stream.filter(
        ({ event }) =>
          event.type === "run.updated" &&
          event.payload.userMessageId === serverMessageId &&
          event.payload.status === "starting",
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
    const now = yield* DateTime.now;
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:stop-release-order:restart-completed"),
          type: "run.updated",
          threadId,
          runId: restart.id,
          occurredAt: now,
          payload: { ...restart, status: "completed", completedAt: now },
        },
      ],
    });
    // Nobody resumes a server message, so it goes; agents' messages wait for the user.
    yield* Fiber.join(serverStarted);
    const runs = (yield* orchestrator.getThreadProjection(threadId)).runs;
    for (const agent of [ahead, behind]) {
      assert.deepInclude(
        runs.find((run) => run.id === agent.run.id),
        {
          status: "queued",
          queueHeld: true,
        },
      );
    }
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("a message the user sends after Stop releases the held queue; an agent's does not", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:stop-release");
    const agentSend = (text: string, mode: "auto" | "queue" | "restart" = "queue") =>
      threads.sendToThread({
        projectId: ProjectId.make("project:thread-stop"),
        commandId: CommandId.make(`agent-send:${text}`),
        threadId,
        messageId: MessageId.make(`message:${threadId}:${text}`),
        text,
        attachments: [],
        mode,
        createdBy: "agent",
        creationSource: "mcp",
      });
    yield* createWatchingThread(threadId, 6);
    yield* send(threadId, "active", "start_immediately");
    yield* send(threadId, "queued before the stop", "queue_after_active");
    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("stop-release"),
      threadId,
    });
    assert.deepEqual((yield* threadState(threadId)).runs, ["interrupted", "queued:held"]);

    // Stop means stopped: an agent's send waits behind the user's held message, and only an
    // explicit restart starts a turn ahead of it.
    const held = yield* agentSend("agent nudge", "auto");
    assert.equal(held.run.queueHeld, true);
    yield* agentSend("agent restart", "restart");
    assert.deepEqual((yield* threadState(threadId)).runs, [
      "interrupted",
      "queued:held",
      "queued:held",
      "starting",
    ]);
    const restart = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
    const now = yield* DateTime.now;
    yield* projections.apply({
      id: EventId.make("event:stop-release:restart-completed"),
      type: "run.updated",
      threadId,
      runId: restart.id,
      occurredAt: now,
      payload: { ...restart, status: "completed", completedAt: now },
    });

    // A scheduled task the user created is not the user coming back.
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("scheduled-send"),
      threadId,
      messageId: MessageId.make(`message:${threadId}:scheduled`),
      text: "Nightly check",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
      scheduledTaskId: ScheduledTaskId.make("scheduled:nightly"),
    });
    const scheduled = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
    assert.deepEqual((yield* threadState(threadId)).runs, [
      "interrupted",
      "queued:held",
      "queued:held",
      "completed",
      "starting",
    ]);
    yield* projections.apply({
      id: EventId.make("event:stop-release:scheduled-completed"),
      type: "run.updated",
      threadId,
      runId: scheduled.id,
      occurredAt: now,
      payload: { ...scheduled, status: "completed", completedAt: now },
    });

    // The user is back: the held messages follow their run, and a wake that
    // queues behind it is not held by the old Stop.
    yield* send(threadId, "back", "start_immediately");
    yield* agentSend("task finished");
    assert.deepEqual((yield* threadState(threadId)).runs, [
      "interrupted",
      "queued",
      "queued",
      "completed",
      "completed",
      "starting",
      "queued",
    ]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("keeps 77 distinct inputs across Stop, reconnect and a compacting restart", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const threadId = ThreadId.make("thread:backlog");
    yield* createWatchingThread(threadId, 1);
    yield* send(threadId, "active", "start_immediately");
    const post = (text: string, mode: "queue" | "steer" | "restart", passive = false) =>
      threads.sendToThread({
        projectId: ProjectId.make("project:thread-stop"),
        commandId: CommandId.make("send:" + text),
        threadId,
        messageId: MessageId.make(text),
        text,
        attachments: [],
        mode,
        ...(passive ? { inboxOnly: true as const } : {}),
        ...(mode === "restart" ? { contextPolicy: "compact" as const } : {}),
        createdBy: "agent",
        creationSource: "mcp",
      });
    const urgent = ["clearance granted", "clearance revoked", "stop immediately"];
    const ordinary = Array.from({ length: 60 }, (_, i) => "instruction " + i);
    for (const text of ordinary) yield* send(threadId, text, "queue_after_active");
    for (let i = 0; i < 14; i++) yield* post("passive " + i, "queue", true);
    for (const text of urgent) yield* post(text, "steer");
    const snapshot = () => orchestrator.getThreadProjection(threadId);
    const before = yield* snapshot();
    const backlog = before.runs.filter((r) => r.status === "queued");
    assert.lengthOf(backlog, 77);
    assert.lengthOf(
      backlog.filter((r) => r.inboxOnly),
      14,
    );
    const ids = backlog.map((r) => r.userMessageId);
    const order = (projection: typeof before) =>
      queuedRunsInDeliveryOrder(projection)
        .filter((r) => ids.includes(r.userMessageId))
        .map((r) => r.userMessageId);
    assert.deepEqual(order(before), [...urgent, ...ids.slice(0, 60)]);
    yield* orchestrator.dispatch({
      type: "thread.stop",
      commandId: CommandId.make("backlog-stop"),
      threadId,
    });
    const held = yield* snapshot();
    assert.isTrue(
      held.runs
        .filter((r) => ids.includes(r.userMessageId) && !r.inboxOnly)
        .every((r) => r.queueHeld),
    );
    yield* post("resume", "restart");
    for (const text of urgent) {
      const retry = yield* post(text, "steer");
      assert.isTrue(retry.dispatch.replayed);
      assert.equal(retry.message.id, text);
    }
    const after = yield* snapshot();
    assert.deepEqual(
      after.runs.filter((r) => ids.includes(r.userMessageId)).map((r) => r.userMessageId),
      ids,
    );
    assert.deepEqual(
      ids.map((id) => after.messages.find((m) => m.id === id)?.text),
      [...ordinary, ...Array.from({ length: 14 }, (_, i) => "passive " + i), ...urgent],
    );
    assert.deepEqual(order(after), order(before));
    assert.equal(after.runs.at(-1)?.afterCompactionMessageId, after.runs.at(-2)?.userMessageId);
  }).pipe(Effect.provide(layerTest)),
);
