import { expect, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import {
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../serverSettings.ts";
import { DOMAIN_EVENT_RESUBSCRIBE_DELAY } from "./DomainEventWatch.fork.ts";
import { FyiFlush } from "./FyiFlush.fork.ts";
import * as BackgroundCompactionService from "./BackgroundCompactionService.ts";
import * as IdleCompactionService from "./IdleCompactionService.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const NOW_MS = Date.parse("2026-12-09T12:00:00.000Z");
const MINUTE_MS = 60_000;
const at = (offset = 0) => DateTime.makeUnsafe(NOW_MS + offset);
const threadId = ThreadId.make("coordinator");
const runId = RunId.make("run-1");
const instanceId = ProviderInstanceId.make("claudeAgent");
const providerThreadId = ProviderThreadId.make("provider-thread");
const modelSelection = { instanceId, model: "claude-opus-5-5" };
const nodeId = NodeId.make("root-node");

const completedRun: OrchestrationV2Run = {
  id: runId,
  threadId,
  ordinal: 1,
  providerInstanceId: instanceId,
  modelSelection,
  providerThreadId,
  userMessageId: MessageId.make("message-1"),
  rootNodeId: nodeId,
  activeAttemptId: null,
  status: "completed",
  requestedAt: at(-MINUTE_MS),
  startedAt: at(-MINUTE_MS),
  completedAt: at(),
  checkpointId: null,
  contextHandoffId: null,
};

const holdNotice: OrchestrationV2Run = {
  ...completedRun,
  id: RunId.make("run-hold-notice"),
  ordinal: 2,
  userMessageId: MessageId.make("message:hold:child:claude:run:stalled"),
  rootNodeId: NodeId.make("notice-node"),
  status: "queued",
  inboxOnly: true,
  inboxFlushAt: at(15 * MINUTE_MS),
  startedAt: null,
  completedAt: null,
};

const projection = (runs: ReadonlyArray<OrchestrationV2Run>): OrchestrationV2ThreadProjection => ({
  thread: {
    id: threadId,
    projectId: ProjectId.make("project"),
    title: "Coordinator",
    createdBy: "user",
    creationSource: "web",
    providerInstanceId: instanceId,
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: providerThreadId,
    lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    createdAt: at(-MINUTE_MS),
    updatedAt: at(),
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: at(),
    deletedAt: null,
  },
  runs: [...runs],
  messages: [
    {
      id: completedRun.userMessageId,
      threadId,
      runId,
      nodeId,
      role: "user",
      text: "Coordinate the children",
      attachments: [],
      streaming: false,
      createdBy: "user",
      creationSource: "web",
      createdAt: at(-MINUTE_MS),
      updatedAt: at(-MINUTE_MS),
    },
  ],
  providerThreads: [
    {
      id: providerThreadId,
      driver: ProviderDriverKind.make("claudeAgent"),
      providerInstanceId: instanceId,
      providerSessionId: null,
      appThreadId: threadId,
      ownerNodeId: nodeId,
      nativeThreadRef: null,
      nativeConversationHeadRef: null,
      status: "idle",
      firstRunOrdinal: 1,
      lastRunOrdinal: 1,
      handoffIds: [],
      forkedFrom: null,
      pendingBackgroundTasks: [],
      createdAt: at(-MINUTE_MS),
      updatedAt: at(),
    },
  ],
  providerTurns: [
    {
      id: ProviderTurnId.make("provider-turn-1"),
      providerThreadId,
      nodeId,
      runAttemptId: null,
      nativeTurnRef: null,
      ordinal: 1,
      status: "completed",
      startedAt: at(-MINUTE_MS),
      completedAt: at(),
      tokenUsage: {
        usedTokens: 250_000,
        promptCacheExpiresAt: DateTime.formatIso(at(10 * MINUTE_MS)),
        updatedAt: DateTime.formatIso(at()),
      },
    },
  ],
  runtimeRequests: [],
  turnItems: [],
  contextTransfers: [],
  attempts: [],
  nodes: [],
  subagents: [],
  providerSessions: [],
  plans: [],
  checkpointScopes: [],
  checkpoints: [],
  contextHandoffs: [],
  visibleTurnItems: [],
  updatedAt: at(),
});

// Incident: Dec 9 main coordinator (children f5ddd901, 0a437a41, 0aeb93b3) got router notices one
// wake at a time. As timed FYIs they wait, and a waiting FYI used to block idle compaction, so the
// cache expired unsent and the next turn paid a cold rewrite. Now: FYIs go out, else compact.
it.effect.each([
  { name: "timed FYIs with compaction on", fyi: true, compaction: true, expect: "flush" },
  { name: "timed FYIs with compaction off", fyi: true, compaction: false, expect: "flush" },
  { name: "no timed FYI with compaction on", fyi: false, compaction: true, expect: "compact" },
  { name: "no timed FYI with compaction off", fyi: false, compaction: false, expect: "nothing" },
] as const)("before the cache expires, $name: $expect", (test) =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const data = projection(test.fyi ? [completedRun, holdNotice] : [completedRun]);
      const actions: Array<string> = [];
      const dependencies = Layer.mergeAll(
        Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({}),
        BackgroundCompactionService.layer,
        Layer.mock(ScheduledTaskService)({
          list: () => Effect.succeed({ tasks: [] }),
          subscribeList: () => Stream.empty,
        }),
        Layer.mock(Orchestrator.OrchestratorV2)({
          hasUnsettledCheckpointCapture: () => Effect.succeed(false),
          domainEventsFromNow: () => Effect.succeed(Stream.empty),
          dispatch: (command) =>
            Effect.sync(() => {
              actions.push(`dispatch ${command.commandId}`);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRecoveryThreadIds: (kind) =>
            Effect.succeed(kind === "idle-compactions" ? [threadId] : []),
          getThread: () => Effect.succeed(data.thread),
          getLastCompactionTokens: () => Effect.succeed(null),
          hasIdleCompactionWait: () => Effect.succeed(true),
          // Like the store, messages load only for the runs named in messageRunIds.
          getThreadRecords: (_threadId, _keys, options) =>
            Effect.succeed({
              ...data,
              messages: data.messages.filter(
                (message) =>
                  message.runId !== null && (options?.messageRunIds ?? []).includes(message.runId),
              ),
            }),
        }),
        Layer.mock(FyiFlush)({
          nextDeadline: () => Effect.succeed(test.fyi ? holdNotice.inboxFlushAt : undefined),
          flush: () => Effect.sync(() => (actions.push("flush"), true)),
        }),
        Layer.mock(ServerSettings.ServerSettingsService)({
          streamChanges: Stream.never,
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            idleCompaction: test.compaction ? "beforeCacheExpires" : "off",
            idleCompactionWaiting: { enabled: true, minTokens: 60_000 },
          }),
        }),
      );
      yield* Effect.gen(function* () {
        const service = yield* IdleCompactionService.make;
        yield* service.start();
        // The cache expires in 10 minutes; the check runs 2 minutes before, well ahead of the
        // FYI's own 15-minute deadline.
        yield* TestClock.adjust(7 * MINUTE_MS);
        expect(actions).toEqual([]);
        yield* TestClock.adjust(2 * MINUTE_MS);
      }).pipe(Effect.provide(dependencies));
      expect(actions).toEqual(
        test.expect === "flush"
          ? ["flush"]
          : test.expect === "compact"
            ? [`dispatch server:idle-compact:${threadId}:${runId}`]
            : [],
      );
    }),
  ),
);

it.effect("sends waiting FYIs once a move pending at the window start is cleared", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const data = projection([completedRun, holdNotice]);
      const actions: Array<string> = [];
      let moving = true;
      const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const dependencies = Layer.mergeAll(
        Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({}),
        BackgroundCompactionService.layer,
        Layer.mock(ScheduledTaskService)({
          list: () => Effect.succeed({ tasks: [] }),
          subscribeList: () => Stream.empty,
        }),
        Layer.mock(Orchestrator.OrchestratorV2)({
          hasUnsettledCheckpointCapture: () => Effect.succeed(false),
          domainEventsFromNow: () => Effect.succeed(Stream.fromQueue(events)),
          dispatch: (command) =>
            Effect.sync(() => {
              actions.push(`dispatch ${command.commandId}`);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRecoveryThreadIds: (kind) =>
            Effect.succeed(kind === "idle-compactions" ? [threadId] : []),
          getThread: () => Effect.succeed(data.thread),
          getLastCompactionTokens: () => Effect.succeed(null),
          hasIdleCompactionWait: () => Effect.succeed(true),
          getThreadRecords: (_threadId, _keys, options) =>
            Effect.succeed({
              ...data,
              messages: data.messages.filter(
                (message) =>
                  message.runId !== null && (options?.messageRunIds ?? []).includes(message.runId),
              ),
            }),
        }),
        // The move refuses the start: the real flush returns false and writes nothing.
        Layer.mock(FyiFlush)({
          nextDeadline: () => Effect.succeed(holdNotice.inboxFlushAt),
          flush: () => Effect.sync(() => (actions.push(moving ? "refused" : "flush"), !moving)),
        }),
        Layer.mock(ServerSettings.ServerSettingsService)({
          streamChanges: Stream.never,
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            idleCompaction: "beforeCacheExpires",
            idleCompactionWaiting: { enabled: true, minTokens: 60_000 },
          }),
        }),
      );
      yield* Effect.gen(function* () {
        const service = yield* IdleCompactionService.make;
        yield* service.start();
        yield* TestClock.adjust(8 * MINUTE_MS + 10_000);
        // Refused: compaction is skipped because the FYI waits, and nothing runs again by itself.
        expect(actions).toEqual(["refused"]);
        yield* TestClock.adjust(20_000);
        expect(actions).toEqual(["refused"]);
        moving = false;
        yield* Queue.offer(events, {
          id: EventId.make("event:move-cleared"),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: at(8 * MINUTE_MS + 30_000),
          payload: data.thread,
        });
        yield* TestClock.adjust(1);
      }).pipe(Effect.provide(dependencies));
      expect(actions).toEqual(["refused", "flush"]);
    }),
  ),
);

// fork.5 audit, Dec 10, 2026: one failed domain event stream stopped idle compaction for good.
it.effect("resubscribes after the event stream fails and rechecks the threads it missed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const data = projection([completedRun]);
      const actions: Array<string> = [];
      // The run completes while the watch is down, so only the catch-up scan finds it.
      let recoveries = 0;
      let subscriptions = 0;
      const dependencies = Layer.mergeAll(
        Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({}),
        BackgroundCompactionService.layer,
        Layer.mock(ScheduledTaskService)({
          list: () => Effect.succeed({ tasks: [] }),
          subscribeList: () => Stream.empty,
        }),
        Layer.mock(Orchestrator.OrchestratorV2)({
          hasUnsettledCheckpointCapture: () => Effect.succeed(false),
          domainEventsFromNow: () =>
            Effect.succeed(
              subscriptions++ === 0 ? Stream.die(new Error("event stream lost")) : Stream.never,
            ),
          dispatch: (command) =>
            Effect.sync(() => {
              actions.push(`dispatch ${command.commandId}`);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRecoveryThreadIds: (kind) =>
            Effect.sync(() => (kind === "idle-compactions" && recoveries++ > 0 ? [threadId] : [])),
          getThread: () => Effect.succeed(data.thread),
          getLastCompactionTokens: () => Effect.succeed(null),
          hasIdleCompactionWait: () => Effect.succeed(true),
          getThreadRecords: (_threadId, _keys, options) =>
            Effect.succeed({
              ...data,
              messages: data.messages.filter(
                (message) =>
                  message.runId !== null && (options?.messageRunIds ?? []).includes(message.runId),
              ),
            }),
        }),
        Layer.mock(FyiFlush)({ nextDeadline: () => Effect.undefined }),
        Layer.mock(ServerSettings.ServerSettingsService)({
          streamChanges: Stream.never,
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            idleCompaction: "beforeCacheExpires",
            idleCompactionWaiting: { enabled: true, minTokens: 60_000 },
          }),
        }),
      );
      yield* Effect.gen(function* () {
        const service = yield* IdleCompactionService.make;
        yield* service.start();
        yield* TestClock.adjust(DOMAIN_EVENT_RESUBSCRIBE_DELAY);
        expect(recoveries).toBe(2);
        yield* TestClock.adjust(9 * MINUTE_MS);
      }).pipe(Effect.provide(dependencies));
      expect(actions).toEqual([`dispatch server:idle-compact:${threadId}:${runId}`]);
    }),
  ),
);
