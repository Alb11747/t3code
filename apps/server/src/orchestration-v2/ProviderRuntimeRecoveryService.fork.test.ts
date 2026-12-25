import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Stream from "effect/Stream";
import * as Option from "effect/Option";
import { assert, it } from "@effect/vitest";
import {
  EventId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import { layerTest, createWatchingThread } from "./ThreadStop.fork.testkit.ts";
import { runEvent } from "./DelegatedCompletionDelivery.fork.testkit.ts";

const layer = ProviderRuntimeRecovery.layer.pipe(
  Layer.provide(IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom))),
  Layer.provideMerge(layerTest),
);

const seed = Effect.fn("seedRecovery")(function* (name: string) {
  const threadId = ThreadId.make(name);
  yield* createWatchingThread(threadId, 1);
  const sink = yield* EventSink.EventSinkV2;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
  const now = yield* DateTime.now;
  const runId = RunId.make(name);
  const providerThreadId = ProviderThreadId.make(name);
  const rootNodeId = NodeId.make(name);
  const event = { threadId, runId, occurredAt: now };
  const node = {
    threadId,
    runId,
    parentNodeId: rootNodeId,
    rootNodeId,
    countsForRun: false,
    providerThreadId,
    providerTurnId: null,
    nativeItemRef: null,
    runtimeRequestId: null,
    checkpointScopeId: null,
    startedAt: now,
    completedAt: null,
  };
  const item = {
    threadId,
    runId,
    providerThreadId,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    title: null,
    startedAt: now,
    completedAt: null,
    updatedAt: now,
  };
  const settled = runEvent({
    threadId,
    runId,
    providerThreadId,
    ordinal: 1,
    status: "completed",
    now,
  });
  const recover = Effect.fn("recover")(function* (
    events: ReadonlyArray<OrchestrationV2DomainEvent>,
  ) {
    yield* sink.write({ events });
    const summary = yield* recovery.recover;
    assert.equal(summary.terminalizedRuns, 0);
    return yield* orchestrator.getThreadProjection(threadId);
  });
  return { threadId, now, providerThreadId, event, node, item, settled, recover };
});

it.effect("expires orphaned approvals from ended runs before command readiness", () =>
  Effect.gen(function* () {
    const { now, event, node, item, settled, recover } = yield* seed("expired-requests");
    const requestId = RuntimeRequestId.make("approval");
    const nodeId = NodeId.make("approval");
    const request = {
      nodeId,
      providerTurnId: null,
      nativeRequestRef: null,
      status: "pending",
      createdAt: now,
      resolvedAt: null,
    } as const;
    const projection = yield* recover([
      settled,
      {
        ...event,
        id: EventId.make("waiting"),
        type: "node.updated",
        payload: {
          ...node,
          id: nodeId,
          kind: "approval_request",
          status: "waiting",
          runtimeRequestId: requestId,
        },
      },
      {
        ...event,
        id: EventId.make("approval"),
        type: "runtime-request.updated",
        payload: {
          ...request,
          id: requestId,
          kind: "command",
          responseCapability: { type: "live", providerSessionId: ProviderSessionId.make("gone") },
        },
      },
      {
        ...event,
        id: EventId.make("question"),
        type: "runtime-request.updated",
        payload: {
          ...request,
          id: RuntimeRequestId.make("question"),
          nodeId: NodeId.make("old-question"),
          kind: "user_input",
          responseCapability: { type: "message" },
        },
      },
      {
        ...event,
        id: EventId.make("item"),
        type: "turn-item.updated",
        payload: {
          ...item,
          id: TurnItemId.make("approval"),
          ordinal: 1,
          nodeId,
          type: "approval_request",
          status: "waiting",
          requestId,
          requestKind: "command",
          prompt: "Approve?",
        },
      },
    ]);
    assert.deepEqual(
      projection.runtimeRequests.map((r) => [r.id, r.status, r.responseCapability.type]).sort(),
      [
        ["approval", "expired", "not_resumable"],
        ["question", "expired", "not_resumable"],
      ],
    );
    assert.equal(projection.nodes[0]?.status, "cancelled");
    assert.equal(projection.turnItems[0]?.status, "cancelled");
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "records cancelled work on the provider thread that lost it after a provider switch",
  () =>
    Effect.gen(function* () {
      const { threadId, now, event, item, settled, providerThreadId, recover } =
        yield* seed("switched");
      const driver = ProviderDriverKind.make("claudeAgent");
      const claude = ProviderInstanceId.make("claude");
      const codexThreadId = ProviderThreadId.make("codex");
      const provider = {
        providerSessionId: null,
        appThreadId: threadId,
        ownerNodeId: null,
        nativeThreadRef: null,
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      } as const;
      const projection = yield* recover([
        {
          ...event,
          id: EventId.make("claude"),
          type: "provider-thread.updated",
          payload: {
            ...provider,
            id: providerThreadId,
            driver,
            providerInstanceId: claude,
            pendingBackgroundTasks: [
              { kind: "background_task", taskId: "task-claude", description: "Watch the build" },
            ],
          },
        },
        {
          ...settled,
          providerInstanceId: claude,
          payload: {
            ...settled.payload,
            providerInstanceId: claude,
            modelSelection: { instanceId: claude, model: "test" },
          },
        },
        {
          ...event,
          id: EventId.make("codex"),
          type: "provider-thread.updated",
          payload: {
            ...provider,
            id: codexThreadId,
            driver: ProviderDriverKind.make("codex"),
            providerInstanceId: ProviderInstanceId.make("codex"),
            firstRunOrdinal: 2,
            lastRunOrdinal: 2,
          },
        },
        runEvent({
          threadId,
          runId: RunId.make("codex"),
          providerThreadId: codexThreadId,
          ordinal: 2,
          status: "completed",
          now,
        }),
        {
          ...event,
          id: EventId.make("background"),
          type: "turn-item.updated",
          payload: {
            ...item,
            id: TurnItemId.make("background"),
            ordinal: 1,
            nodeId: null,
            type: "subagent",
            status: "running",
            origin: "provider_native",
            subagentId: NodeId.make("background"),
            driver,
            providerInstanceId: claude,
            childThreadId: null,
            prompt: "Watch",
            result: null,
          },
        },
      ]);
      assert.deepEqual(
        projection.runs.map((r) => [r.id, r.restartCancelledBackgroundWork?.map((w) => w.kind)]),
        [
          [event.runId, ["subagent", "task"]],
          [RunId.make("codex"), undefined],
        ],
      );
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "terminalizes a leftover nonpersistent dynamic_tool on a settled run after process loss",
  () =>
    Effect.gen(function* () {
      const { event, node, item, settled, recover } = yield* seed("orphan-tools");
      const events: OrchestrationV2DomainEvent[] = [settled];
      for (const [toolName, input] of [
        ["t3-code.t3_thread_wait", { threadId: "child", timeoutMs: 30000 }],
        ["grok.monitor", { persistent: true, command: "tail -f" }],
      ] as const) {
        const nodeId = NodeId.make(toolName);
        events.push(
          {
            ...event,
            id: EventId.make("node:" + toolName),
            type: "node.updated",
            payload: { ...node, id: nodeId, kind: "tool_call", status: "running" },
          },
          {
            ...event,
            id: EventId.make("item:" + toolName),
            type: "turn-item.updated",
            payload: {
              ...item,
              id: TurnItemId.make(toolName),
              ordinal: events.length,
              nodeId,
              type: "dynamic_tool",
              status: "running",
              toolName,
              input,
            },
          },
        );
      }
      const projection = yield* recover(events);
      for (const rows of [projection.nodes, projection.turnItems])
        assert.deepEqual(rows.map((r) => [r.id, r.status]).sort(), [
          ["grok.monitor", "cancelled"],
          ["t3-code.t3_thread_wait", "cancelled"],
        ]);
    }).pipe(Effect.provide(layer)),
);
it.effect.each(["startup", "shutdown"] as const)(
  "preserves held starts while clearing stale background work on %s",
  (trigger) =>
    Effect.gen(function* () {
      const { threadId, now, item, settled } = yield* seed("held-background");
      const engine = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const held = runEvent({
        threadId,
        runId: RunId.make("held"),
        ordinal: 2,
        status: "starting",
        now,
      });
      const hold = { token: EventId.make("usage-hold"), reason: "paused" as const, resetAt: null };
      const id = TurnItemId.make("stale-command");
      yield* sink.write({
        events: [
          { ...settled, payload: { ...settled.payload, providerThreadId: null } },
          {
            ...held,
            payload: { ...held.payload, startedAt: null, completedAt: null, codexUsageHold: hold },
          },
          {
            type: "turn-item.updated",
            id: EventId.make("stale-command"),
            threadId,
            occurredAt: now,
            payload: {
              ...item,
              id,
              providerThreadId: null,
              nodeId: null,
              runId: null,
              type: "command_execution",
              input: "check",
              output: "",
              status: "running",
              ordinal: 1,
            },
          },
        ],
      });
      const before = yield* engine.getThreadProjection(threadId);
      assert.isEmpty(before.providerThreads);
      const afterSequence = yield* engine.getThreadEventSequence(threadId);
      const summary =
        yield* (yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService).reconcile(trigger);
      assert.equal(summary.terminalizedRuns, 0);
      const after = yield* engine.getThreadProjection(threadId);
      assert.deepEqual(after.runs, before.runs);
      assert.equal(after.turnItems.find((row) => row.id === id)?.status, "cancelled");
      const stored = yield* engine
        .streamStoredEventsFrom({ threadId, afterSequence, eventType: "turn-item.updated" })
        .pipe(Stream.runHead);
      assert.equal(
        Option.getOrThrow(stored).event.providerInstanceId,
        before.thread.providerInstanceId,
      );
    }).pipe(Effect.provide(layer)),
);
