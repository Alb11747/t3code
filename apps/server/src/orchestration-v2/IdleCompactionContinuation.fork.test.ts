import { expect, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import {
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as BackgroundCompactionService from "./BackgroundCompactionService.ts";
import * as IdleCompactionService from "./IdleCompactionService.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const NOW_MS = Date.parse("2026-12-10T12:43:00.000Z");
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

const projection = (provider?: number): OrchestrationV2ThreadProjection => ({
  thread: {
    id: threadId,
    projectId: ProjectId.make("project"),
    title: "Coordinator",
    ...(provider === undefined ? {} : { compactionLimits: { provider } }),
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
  runs: [completedRun],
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
        usedTokens: 101_000,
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

// Incident: on Dec 10, 2026, the main coordinator (thread e2bff553) sat idle at about 101K tokens
// in the waiting tier from 12:43Z to 16:10Z. Counting only the cold rewrite put the minimum near
// 121K, so it never compacted; its cache expired and the next turn rewrote about 105K. Counting
// the continuation, a thread that compacts at 140K should compact from about 88K.
it.effect.each([
  { name: "last compacted at 140K", lastCompaction: 140_000, limit: undefined, compacts: true },
  {
    name: "with a 140K limit and no compaction",
    lastCompaction: null,
    limit: 140_000,
    compacts: true,
  },
  // The measured point wins over a backstop limit, as coordinators keep 500K for safety.
  {
    name: "last compacted at 140K under a 500K limit",
    lastCompaction: 140_000,
    limit: 500_000,
    compacts: true,
  },
  {
    name: "with a 500K limit and no compaction",
    lastCompaction: null,
    limit: 500_000,
    compacts: false,
  },
  {
    name: "with no compaction or limit (1M)",
    lastCompaction: null,
    limit: undefined,
    compacts: false,
  },
] as const)("a waiting Opus thread idle at 101K $name compacts: $compacts", (test) =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const data = projection(test.limit);
      const dispatched: Array<string> = [];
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
              dispatched.push(command.commandId);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRecoveryThreadIds: (kind) =>
            Effect.succeed(kind === "idle-compactions" ? [threadId] : []),
          getThread: () => Effect.succeed(data.thread),
          getLastCompactionTokens: () => Effect.succeed(test.lastCompaction),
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
        Layer.mock(ServerSettings.ServerSettingsService)({
          streamChanges: Stream.never,
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            idleCompaction: "beforeCacheExpires",
          }),
        }),
      );
      yield* Effect.gen(function* () {
        const service = yield* IdleCompactionService.make;
        yield* service.start();
        // The cache expires in 10 minutes; the check runs 2 minutes before.
        yield* TestClock.adjust(9 * MINUTE_MS);
      }).pipe(Effect.provide(dependencies));
      expect(dispatched).toEqual(test.compacts ? [`server:idle-compact:${threadId}:${runId}`] : []);
    }),
  ),
);

// Incident: on Dec 11, 2026, a delegated Opus child ended its fourth run at about 505K tokens
// still listing a background command it marked with t3_background_wait. The skip for delegated
// tasks whose background work holds the report left no window, so the parent's next message
// rewrote its expired cache cold. Such a child compacts in the waiting tier.
it.effect("a resumed delegated child awaiting a background command compacts before expiry", () =>
  Effect.scoped(
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const base = projection();
      const data: OrchestrationV2ThreadProjection = {
        ...base,
        thread: {
          ...base.thread,
          createdBy: "agent",
          creationSource: "mcp",
          lineage: {
            rootThreadId: ThreadId.make("parent"),
            parentThreadId: ThreadId.make("parent"),
            relationshipToParent: "subagent",
          },
        },
        runs: [{ ...completedRun, ordinal: 4 }],
        providerThreads: [
          {
            ...base.providerThreads[0]!,
            pendingBackgroundTasks: [{ taskId: "gate", kind: "command", awaited: true }],
          },
        ],
        providerTurns: [
          {
            ...base.providerTurns[0]!,
            tokenUsage: {
              usedTokens: 505_000,
              promptCacheExpiresAt: DateTime.formatIso(at(60 * MINUTE_MS)),
              updatedAt: DateTime.formatIso(at()),
            },
          },
        ],
      };
      const dispatched: Array<string> = [];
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
              dispatched.push(command.commandId);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRecoveryThreadIds: (kind) =>
            Effect.succeed(kind === "idle-compactions" ? [threadId] : []),
          getThread: () => Effect.succeed(data.thread),
          getLastCompactionTokens: () => Effect.succeed(null),
          hasIdleCompactionWait: () => Effect.succeed(false),
          getThreadRecords: (_threadId, _keys, options) =>
            Effect.succeed({
              ...data,
              messages: data.messages.filter(
                (message) =>
                  message.runId !== null && (options?.messageRunIds ?? []).includes(message.runId),
              ),
            }),
        }),
        Layer.mock(ServerSettings.ServerSettingsService)({
          streamChanges: Stream.never,
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            idleCompaction: "beforeCacheExpires",
            // Only the awaited command can make it compact: it must count as waiting.
            idleCompactionOpen: { enabled: false },
          }),
        }),
      );
      yield* Effect.gen(function* () {
        const service = yield* IdleCompactionService.make;
        yield* service.start();
        yield* TestClock.adjust(59 * MINUTE_MS);
      }).pipe(Effect.provide(dependencies));
      expect(dispatched).toEqual([`server:idle-compact:${threadId}:${runId}`]);
    }),
  ),
);
