import { buildNotices } from "./DelegatedCompletionDelivery.fork.testkit.ts";
import { assert } from "@effect/vitest";
import type { ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import {
  CommandId,
  EventId,
  MessageId,
  ProviderThreadId,
  ProviderTurnId,
  type NodeId,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2StoredEvent,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { ServerActivation } from "../serverActivation.ts";
import * as DelegatedTaskHoldReactor from "./DelegatedTaskHoldReactor.fork.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

/** Seeds a parent whose delegated child has finished its original task. */
export type SeedFinishedChild<E, R> = (
  name: string,
  options: { readonly parentBusy: boolean },
) => Effect.Effect<{ readonly parentThreadId: ThreadId; readonly childThreadId: ThreadId }, E, R>;

const waitForTask = (afterSequence: number, taskId: NodeId, status: string) =>
  Effect.gen(function* () {
    const eventSink = yield* EventSink.EventSinkV2;
    const stored = yield* eventSink.stream({ afterSequence, eventType: "subagent.updated" }).pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "subagent.updated" &&
          stored.event.payload.id === taskId &&
          stored.event.payload.status === status,
      ),
      Stream.take(1),
      Stream.runHead,
    );
    return Option.getOrThrow(stored) satisfies OrchestrationV2StoredEvent;
  });

// A client (no sender thread) sends a follow-up that queues behind the child's running turn;
// Stop on the child, as task_cancel on another of its tasks does, then holds it.
const holdClientFollowUp = <E, R>(
  seed: SeedFinishedChild<E, R>,
  name: string,
  options: { readonly parentBusy: boolean },
  parked = false,
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const { parentThreadId, childThreadId } = yield* seed(name, options);
    yield* orchestrator.recoverDelegatedTasks;
    const send = (text: string, senderThreadId?: ThreadId) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        createdBy: "agent",
        creationSource: "mcp",
        commandId: CommandId.make(`command:${name}:${text}`),
        threadId: childThreadId,
        ...(senderThreadId === undefined ? {} : { senderThreadId }),
        messageId: MessageId.make(`message:${name}:${text}`),
        text,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
      });
    yield* send("active", parentThreadId);
    yield* send("from-client");
    const before = yield* orchestrator.getThreadProjection(childThreadId);
    const active = before.runs.find((run) => run.ordinal === 2)!;
    const queued = before.runs.find((run) => run.ordinal === 3)!;
    assert.equal(queued.status, "queued");
    const taskId = queued.delegatedTaskId!;
    if (parked)
      yield* eventSink.write({
        events: [
          {
            type: "run.updated",
            id: EventId.make("park-follow-up"),
            threadId: childThreadId,
            runId: queued.id,
            occurredAt: yield* DateTime.now,
            payload: {
              ...queued,
              waitsForBackgroundWork: {
                reason: "claude_replacement",
                afterRunId: active.id,
                work: ["shell"],
              },
            },
          },
        ],
      });
    const stopSequence = yield* eventSink.latestSequence();
    yield* orchestrator.dispatch({
      type: "thread.stop",
      threadId: childThreadId,
      commandId: CommandId.make(`command:${name}:stop`),
    });
    const held = yield* waitForTask(stopSequence, taskId, "idle");
    return { parentThreadId, childThreadId, active, queued, taskId, held };
  });

const heldWakes = (projection: Pick<OrchestrationV2ThreadProjection, "messages">, taskId: NodeId) =>
  projection.messages.filter(
    (message) =>
      message.notification?.source.kind === "delegated_task" &&
      message.notification.source.taskIds.includes(taskId),
  );

/** Hold notices the owner received from either the delegated task or its reporting relationship. */
const holdNotices = (
  childThreadId: ThreadId,
  projection: Pick<OrchestrationV2ThreadProjection, "messages">,
  taskId: NodeId,
) =>
  projection.messages.filter(
    (message) =>
      (message.notification?.source.kind === "delegated_task" &&
        message.notification.source.taskIds.includes(taskId)) ||
      (message.notification?.source.kind === "reporting_thread" &&
        message.notification.source.childThreadId === childThreadId),
  );

export const verifyHeldFollowUpWakesOwner = <E, R>(seed: SeedFinishedChild<E, R>, parked = false) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const reactor = yield* DelegatedTaskHoldReactor.DelegatedTaskHoldReactor;
    const { parentThreadId, childThreadId, taskId, held } = yield* holdClientFollowUp(
      seed,
      parked ? "held-claude-followup" : "held-client-followup",
      { parentBusy: true },
      parked,
    );
    yield* reactor.handle(held.event);
    // A changed task timestamp during the same hold sends nothing more.
    if (held.event.type !== "subagent.updated") throw new Error("Expected a held task update");
    yield* reactor.handle({
      ...held.event,
      payload: {
        ...held.event.payload,
        updatedAt: DateTime.add(held.event.payload.updatedAt, { seconds: 1 }),
      },
    });
    const parent = yield* orchestrator.getThreadProjection(parentThreadId);
    const wakes = heldWakes(parent, taskId);
    assert.equal(wakes.length, 1);
    assert.include(wakes[0]!.text, `queue of thread ${childThreadId}`);
    assert.include(wakes[0]!.text, "task_cancel");
    const wakeRun = parent.runs.find((run) => run.userMessageId === wakes[0]!.id)!;
    assert.equal(wakeRun.status, "queued");
    if (parked) return;

    // A person's message releases the queue and runs ahead of the follow-up.
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      threadId: childThreadId,
      commandId: CommandId.make("command:held-client-followup:resume"),
      messageId: MessageId.make("message:held-client-followup:resume"),
      text: "Run this first.",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "queue_after_active" },
    });
    const ownerRun = parent.runs.find((run) => run.status === "running")!;
    const now = yield* DateTime.now;
    const endedSequence = yield* eventSink.latestSequence();
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event:held-client-followup-owner-ended"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: ownerRun.id,
          occurredAt: now,
          payload: { ...ownerRun, status: "completed", completedAt: now },
        },
      ],
    });
    yield* eventSink.stream({ afterSequence: endedSequence, eventType: "run.updated" }).pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "run.updated" &&
          stored.event.payload.id === wakeRun.id &&
          stored.event.payload.status === "cancelled",
      ),
      Stream.take(1),
      Stream.runDrain,
    );
    const stopSequence = yield* eventSink.latestSequence();
    yield* orchestrator.dispatch({
      type: "thread.stop",
      threadId: childThreadId,
      commandId: CommandId.make("command:held-client-followup:stop-again"),
    });
    const heldAgain = yield* waitForTask(stopSequence, taskId, "idle");
    yield* reactor.handle(heldAgain.event);
    const after = yield* orchestrator.getThreadProjection(parentThreadId);
    const second = heldWakes(after, taskId).find((message) => message.id !== wakes[0]!.id);
    assert.isDefined(second);
    assert.notEqual(
      after.runs.find((run) => run.userMessageId === second?.id)?.status,
      "cancelled",
    );
  }).pipe(
    // As server.ts wires it.
    Effect.provide(DelegatedTaskHoldReactor.layer.pipe(Layer.provide(ProjectionStore.layer))),
  );

export const verifyHoldBeforeActivation = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.scoped(
    Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const reactor = yield* DelegatedTaskHoldReactor.DelegatedTaskHoldReactor;
      const activation = yield* Deferred.make<void>();
      yield* reactor
        .start()
        .pipe(Effect.provideService(ServerActivation, Deferred.await(activation)));
      const { parentThreadId, taskId } = yield* holdClientFollowUp(seed, "held-before-activation", {
        parentBusy: true,
      });
      const afterSequence = yield* eventSink.latestSequence();
      yield* Deferred.succeed(activation, undefined);
      yield* eventSink.stream({ afterSequence, eventType: "message.updated" }).pipe(
        Stream.filter(
          ({ event }) =>
            event.type === "message.updated" &&
            event.threadId === parentThreadId &&
            event.payload.notification?.source.kind === "delegated_task" &&
            event.payload.notification.source.taskIds.includes(taskId),
        ),
        Stream.take(1),
        Stream.runDrain,
      );
    }),
  ).pipe(Effect.provide(DelegatedTaskHoldReactor.layer.pipe(Layer.provide(ProjectionStore.layer))));

export const verifyUsageHoldWakesOwner = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const reactor = yield* DelegatedTaskHoldReactor.DelegatedTaskHoldReactor;
    const { parentThreadId, childThreadId } = yield* seed("delegated-usage-hold", {
      parentBusy: true,
    });
    yield* orchestrator.recoverDelegatedTasks;
    // The delegated parent is also the child's local reporting owner, with reporting off.
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("command:delegated-usage-hold:report-to"),
      threadId: childThreadId,
      reportTo: { threadId: parentThreadId, on: "never" },
    });
    const notices = yield* buildNotices;
    const observe = (event: Parameters<typeof reactor.handle>[0]) =>
      Effect.andThen(reactor.handle(event), notices.handle(event));
    const messageId = MessageId.make("message:delegated-usage-hold:child");
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("command:delegated-usage-hold:child"),
      threadId: childThreadId,
      messageId,
      senderThreadId: parentThreadId,
      text: "Run the checks.",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    // This fixture simulates the hold directly. Do not start its fake turn when another test drains effects.
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    yield* outbox.cancelUnsettled({
      threadId: childThreadId,
      effectTypes: ["provider-turn.start"],
      reason: "The test simulates the usage hold without starting a provider turn.",
    });
    const child = yield* orchestrator.getThreadProjection(childThreadId);
    const run = child.runs.find((row) => row.userMessageId === messageId)!;
    assert.isDefined(run.delegatedTaskId);
    const now = yield* DateTime.now;
    const releaseAt = DateTime.formatIso(DateTime.add(now, { seconds: 30 }));
    const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 4 }));
    const providerTurnId = ProviderTurnId.make("provider-turn:delegated-usage-hold");
    const providerThreadId =
      run.providerThreadId ?? ProviderThreadId.make("provider-thread:delegated-usage-hold");
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event:delegated-usage-hold:provider-turn"),
          type: "provider-turn.updated",
          threadId: childThreadId,
          occurredAt: now,
          payload: {
            id: providerTurnId,
            providerThreadId,
            nodeId: run.rootNodeId!,
            runAttemptId: run.activeAttemptId,
            nativeTurnRef: null,
            ordinal: 1,
            status: "running",
            startedAt: now,
            completedAt: null,
          },
        },
      ],
    });
    const quotaWaitSince = DateTime.formatIso(now);
    const hold = {
      id: EventId.make("event:delegated-usage-hold:opened"),
      type: "turn-item.updated" as const,
      threadId: childThreadId,
      runId: run.id,
      occurredAt: now,
      payload: {
        id: TurnItemId.make("item:delegated-usage-hold:opened"),
        threadId: childThreadId,
        runId: run.id,
        nodeId: run.rootNodeId,
        providerThreadId,
        providerTurnId,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 10,
        type: "system_notice" as const,
        status: "running" as const,
        title: "Usage hold",
        message: "Usage hold",
        startedAt: now,
        completedAt: null,
        updatedAt: now,
        keepWarm: {
          kind: "pin" as const,
          protectedReserve: true as const,
          releaseAt,
          resetAt,
          quotaWaitSince,
        },
      },
    };
    const stale = {
      ...hold,
      id: EventId.make("event:delegated-usage-hold:stale"),
      payload: {
        ...hold.payload,
        id: TurnItemId.make("item:delegated-usage-hold:stale"),
        keepWarm: {
          ...hold.payload.keepWarm,
          quotaWaitSince: DateTime.formatIso(DateTime.subtract(now, { seconds: 1 })),
        },
      },
    };
    yield* eventSink.write({ events: [stale] });
    // Evidence from an earlier request is not this task's hold.
    yield* reactor.handle(stale);
    assert.lengthOf(
      heldWakes(yield* orchestrator.getThreadProjection(parentThreadId), run.delegatedTaskId!),
      0,
    );
    yield* eventSink.write({
      events: [
        {
          ...stale,
          id: EventId.make("event:delegated-usage-hold:stale-cleared"),
          payload: { ...stale.payload, status: "completed", completedAt: now },
        },
        hold,
      ],
    });
    yield* observe(hold);
    yield* observe({
      ...hold,
      payload: { ...hold.payload, keepWarm: { ...hold.payload.keepWarm, releaseAt: resetAt } },
    });
    const parent = yield* orchestrator.getThreadProjection(parentThreadId);
    const wakes = holdNotices(childThreadId, parent, run.delegatedTaskId!);
    assert.lengthOf(wakes, 1);
    const [wake] = wakes;
    assert.include(wake!.text, "The router's reason: usage reserve.");
    assert.include(wake!.text, resetAt);
    const firstWakeRun = parent.runs.find((row) => row.userMessageId === wake!.id)!;
    assert.equal(firstWakeRun.status, "queued");

    // A router check ends the notice and reopens the same hold under a new item id.
    const recycled = {
      ...hold,
      id: EventId.make("event:delegated-usage-hold:recycled"),
      payload: {
        ...hold.payload,
        id: TurnItemId.make("item:delegated-usage-hold:recycled"),
        keepWarm: { ...hold.payload.keepWarm, releaseAt: resetAt },
      },
    };
    yield* eventSink.write({
      events: [
        {
          ...hold,
          id: EventId.make("event:delegated-usage-hold:checked"),
          payload: { ...hold.payload, status: "completed", completedAt: now },
        },
        recycled,
      ],
    });
    yield* observe(recycled);
    assert.lengthOf(
      holdNotices(
        childThreadId,
        yield* orchestrator.getThreadProjection(parentThreadId),
        run.delegatedTaskId!,
      ),
      1,
    );

    // A cold admission recheck restarts the wait's start time; the hold is unchanged.
    const coldRecheck = {
      ...recycled,
      id: EventId.make("event:delegated-usage-hold:cold-recheck"),
      payload: {
        ...recycled.payload,
        keepWarm: {
          ...recycled.payload.keepWarm,
          quotaWaitSince: DateTime.formatIso(DateTime.add(now, { seconds: 1 })),
        },
      },
    };
    yield* eventSink.write({ events: [coldRecheck] });
    yield* observe(coldRecheck);
    assert.lengthOf(
      holdNotices(
        childThreadId,
        yield* orchestrator.getThreadProjection(parentThreadId),
        run.delegatedTaskId!,
      ),
      1,
    );

    // Router rechecks re-derive the reset; jitter of a second or less across a minute boundary is
    // the same hold, as is a new release time.
    for (const [label, shiftMs] of [
      ["early", -200],
      ["late", 1000],
    ] as const) {
      const jittered = {
        ...coldRecheck,
        id: EventId.make(`event:delegated-usage-hold:jitter-${label}`),
        // The same notice item, so clearing it below ends the hold.
        payload: {
          ...coldRecheck.payload,
          keepWarm: {
            ...coldRecheck.payload.keepWarm,
            resetAt: DateTime.formatIso(DateTime.add(now, { hours: 4, milliseconds: shiftMs })),
            releaseAt: DateTime.formatIso(DateTime.add(now, { seconds: 90 })),
          },
        },
      };
      yield* eventSink.write({ events: [jittered] });
      yield* observe(jittered);
      assert.lengthOf(
        holdNotices(
          childThreadId,
          yield* orchestrator.getThreadProjection(parentThreadId),
          run.delegatedTaskId!,
        ),
        1,
      );
    }

    const reopened = {
      ...hold,
      id: EventId.make("event:delegated-usage-hold:reopened"),
      payload: {
        ...hold.payload,
        id: TurnItemId.make("item:delegated-usage-hold:reopened"),
        keepWarm: {
          kind: "pin" as const,
          reason: "short_cap" as const,
          releaseAt,
          resetAt,
          quotaWaitSince,
        },
      },
    };
    yield* eventSink.write({
      events: [
        {
          ...recycled,
          id: EventId.make("event:delegated-usage-hold:cleared"),
          payload: { ...recycled.payload, status: "completed", completedAt: now },
        },
        reopened,
      ],
    });
    yield* observe(reopened);
    yield* observe({
      ...reopened,
      payload: {
        ...reopened.payload,
        keepWarm: { ...reopened.payload.keepWarm, releaseAt: resetAt },
      },
    });
    // A hold that ends and recurs with only different flags is the same hold for the owner.
    assert.lengthOf(
      holdNotices(
        childThreadId,
        yield* orchestrator.getThreadProjection(parentThreadId),
        run.delegatedTaskId!,
      ),
      1,
    );

    // A warm stall and a pin hold are different kinds; back to the pin, the owner hears again.
    type HoldPayload = Omit<typeof reopened.payload, "keepWarm"> & {
      readonly keepWarm: ClaudeKeepWarmHold;
    };
    let previous: { readonly id: EventId; readonly payload: HoldPayload } = reopened;
    const observeHold = (name: string, keepWarm: ClaudeKeepWarmHold) =>
      Effect.gen(function* () {
        const next = {
          ...reopened,
          id: EventId.make(`event:delegated-usage-hold:${name}`),
          payload: {
            ...reopened.payload,
            id: TurnItemId.make(`item:delegated-usage-hold:${name}`),
            keepWarm,
          },
        };
        yield* eventSink.write({
          events: [
            {
              ...previous,
              type: "turn-item.updated" as const,
              threadId: childThreadId,
              runId: run.id,
              occurredAt: now,
              id: EventId.make(`event:delegated-usage-hold:${name}-closes-previous`),
              payload: { ...previous.payload, status: "completed", completedAt: now },
            },
            next,
          ],
        });
        yield* observe(next);
        previous = next;
        return holdNotices(
          childThreadId,
          yield* orchestrator.getThreadProjection(parentThreadId),
          run.delegatedTaskId!,
        );
      });
    // One notice per run and kind, and per account for a held wait (router rule wait-reports).
    const { kind: _pin, ...stalled } = hold.payload.keepWarm;
    const afterStall = yield* observeHold("stalled", stalled);
    assert.lengthOf(afterStall, 2);
    assert.isTrue(afterStall.some((row) => row.text.includes("is stalled")));
    // Back to held is a kind change again, so the owner hears it once more.
    assert.lengthOf(yield* observeHold("first-again", hold.payload.keepWarm), 3);
    const otherAccount = { ...hold.payload.keepWarm, account: "other@example.com" };
    assert.lengthOf(yield* observeHold("other-account", otherAccount), 4);
    assert.lengthOf(
      yield* observeHold("other-account-rechecked", { ...otherAccount, releaseAt: resetAt }),
      4,
    );
    // Back on the first account is another change; reset and check times are details of a wait.
    const unknown = { ...hold.payload.keepWarm, resetUnknown: true, resetAt: releaseAt };
    assert.lengthOf(yield* observeHold("unknown-reset", unknown), 5);
    const laterResetAt = DateTime.formatIso(DateTime.add(now, { hours: 5 }));
    assert.lengthOf(
      yield* observeHold("known-reset", { ...hold.payload.keepWarm, resetAt: laterResetAt }),
      5,
    );

    // The wait ends; past the poll grace its queued notices are stale and never reach the owner.
    yield* eventSink.write({
      events: [
        {
          ...previous,
          type: "turn-item.updated" as const,
          threadId: childThreadId,
          runId: run.id,
          occurredAt: now,
          id: EventId.make("event:delegated-usage-hold:wait-ended"),
          payload: { ...previous.payload, status: "completed", completedAt: now },
        },
      ],
    });
    yield* TestClock.adjust("46 seconds");

    const endedSequence = yield* eventSink.latestSequence();
    const ownerRun = parent.runs.find((row) => row.status === "running")!;
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event:delegated-usage-hold:owner-ended"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: ownerRun.id,
          occurredAt: now,
          payload: { ...ownerRun, status: "completed", completedAt: now },
        },
      ],
    });
    const firstWakeOutcome = yield* eventSink
      .stream({
        afterSequence: endedSequence,
        eventType: "run.updated",
      })
      .pipe(
        Stream.filter(
          (stored) =>
            stored.event.type === "run.updated" && stored.event.payload.id === firstWakeRun.id,
        ),
        Stream.runHead,
      );
    const firstWakeEvent = Option.getOrThrow(firstWakeOutcome).event;
    assert.isTrue(
      firstWakeEvent.type === "run.updated" && firstWakeEvent.payload.status === "cancelled",
    );
  }).pipe(
    Effect.provide(DelegatedTaskHoldReactor.layer.pipe(Layer.provide(ProjectionStore.layer))),
  );

export const verifyCodexHoldWakesOwner = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const reactor = yield* DelegatedTaskHoldReactor.DelegatedTaskHoldReactor;
    const { parentThreadId, childThreadId } = yield* seed("delegated-codex-hold", {
      parentBusy: true,
    });
    yield* orchestrator.recoverDelegatedTasks;
    // The parent is also the thread its child reports to.
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("command:delegated-codex-hold:report-to"),
      threadId: childThreadId,
      reportTo: { threadId: parentThreadId },
    });
    const notices = yield* buildNotices;
    const messageId = MessageId.make("message:delegated-codex-hold:child");
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("command:delegated-codex-hold:child"),
      threadId: childThreadId,
      messageId,
      senderThreadId: parentThreadId,
      text: "Run the checks.",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    const child = yield* orchestrator.getThreadProjection(childThreadId);
    const run = child.runs.find((row) => row.userMessageId === messageId)!;
    const taskId = run.delegatedTaskId!;
    assert.isDefined(taskId);
    const now = yield* DateTime.now;
    const token = EventId.make("event:delegated-codex-hold");
    const hold = {
      id: token,
      type: "run.updated" as const,
      threadId: childThreadId,
      runId: run.id,
      occurredAt: now,
      payload: {
        ...run,
        status: "starting" as const,
        codexUsageHold: {
          token,
          reason: "usage-limit" as const,
          resetAt: DateTime.formatIso(DateTime.add(now, { minutes: 30 })),
        },
      },
    };
    yield* sink.write({ events: [hold] });
    yield* reactor.recover();
    yield* reactor.handle(hold);
    yield* notices.handle(hold);
    const parent = yield* orchestrator.getThreadProjection(parentThreadId);
    const wakes = heldWakes(parent, taskId);
    assert.lengthOf(wakes, 1);
    const { resetAt } = hold.payload.codexUsageHold;
    assert.deepEqual(
      parent.messages.filter(({ text }) => text.includes(resetAt)).map(({ id }) => id),
      [wakes[0]!.id],
    );

    const released = {
      ...hold,
      id: EventId.make("event:delegated-codex-hold:released"),
      payload: { ...hold.payload, status: "running" as const, codexUsageHold: null },
    };
    yield* sink.write({ events: [released] });
    yield* reactor.handle(released);
    yield* notices.handle(released);
    const after = yield* orchestrator.getThreadProjection(parentThreadId);
    assert.equal(after.runs.find((row) => row.userMessageId === wakes[0]!.id)?.status, "cancelled");

    // A stopped parent's task sends no notice of its own, so the reporting relationship does.
    const task = after.subagents.find((row) => row.id === taskId)!;
    const again = {
      ...hold,
      id: EventId.make("event:delegated-codex-hold:again"),
      payload: {
        ...hold.payload,
        codexUsageHold: {
          ...hold.payload.codexUsageHold,
          token: EventId.make("event:delegated-codex-hold:again"),
          resetAt: DateTime.formatIso(DateTime.add(now, { minutes: 90 })),
        },
      },
    };
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:delegated-codex-hold:disposed"),
          type: "subagent.updated",
          threadId: parentThreadId,
          nodeId: taskId,
          occurredAt: now,
          payload: {
            ...task,
            completionDelivery: { state: "disposed", observedByRunId: null },
          },
        },
        again,
      ],
    });
    yield* reactor.handle(again);
    yield* notices.handle(again);
    const reported = yield* orchestrator.getThreadProjection(parentThreadId);
    assert.deepEqual(
      reported.messages
        .filter(({ text }) => text.includes(again.payload.codexUsageHold.resetAt))
        .map(({ notification }) => notification?.source.kind),
      ["reporting_thread"],
    );
  }).pipe(
    Effect.provide(DelegatedTaskHoldReactor.layer.pipe(Layer.provide(ProjectionStore.layer))),
  );

export const verifySettledFollowUpSaysUnread = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const { parentThreadId, childThreadId, active, taskId } = yield* holdClientFollowUp(
      seed,
      "settled-client-followup",
      { parentBusy: false },
    );
    const endedSequence = yield* eventSink.latestSequence();
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("event:settled-client-followup-active-ended"),
          type: "run.updated",
          threadId: childThreadId,
          runId: active.id,
          occurredAt: now,
          payload: { ...active, status: "interrupted", startedAt: now, completedAt: now },
        },
      ],
    });
    const activeTask = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === active.delegatedTaskId,
    )!;
    if (activeTask.result === null) {
      yield* waitForTask(endedSequence, active.delegatedTaskId!, "interrupted");
    }
    const settleSequence = yield* eventSink.latestSequence();
    yield* orchestrator.dispatch({
      type: "thread.settle",
      threadId: childThreadId,
      commandId: CommandId.make("command:settled-client-followup:settle"),
    });
    yield* waitForTask(settleSequence, taskId, "cancelled");
    const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === taskId,
    )!;
    assert.equal(
      task.result,
      "The child never read this message: it was cancelled before its run started, while held in the child's queue, when the child's thread settled. Send it again if it is still needed.",
    );
  });
