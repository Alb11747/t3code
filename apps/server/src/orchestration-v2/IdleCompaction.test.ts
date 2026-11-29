import { describe, expect, it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  EventId,
  GuestMessageId,
  GuestShareId,
  MessageId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadProjection,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  RuntimeRequestId,
  type ScheduledTask,
  ScheduledTaskError,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Queue from "effect/Queue";
import * as Tracer from "effect/Tracer";
import * as TestClock from "effect/testing/TestClock";

import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as IdleCompactionService from "./IdleCompactionService.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

import {
  codexIdleCompactionPolicy,
  compactOnceApplies,
  idleCompactionCompactsByPlan,
  idleCompactionScope,
  idleCompactionWindow,
  type IdleCompactionPolicy,
  type IdleCompactionRecords,
} from "./IdleCompaction.ts";

const NOW_MS = Date.parse("2026-10-19T12:00:00.000Z");
const MINUTE_MS = 60_000;
const at = (offset = 0) => DateTime.makeUnsafe(NOW_MS + offset);
const threadId = ThreadId.make("idle-thread");
const runId = RunId.make("run-1");
const instanceId = ProviderInstanceId.make("claudeAgent");
const providerThreadId = ProviderThreadId.make("provider-thread");
const modelSelection = { instanceId, model: "claude-opus-5-5" };

const guestShare = {
  id: GuestShareId.make("guest-share"),
  host: "guest.example",
  createdAt: DateTime.formatIso(at()),
  expiresAt: DateTime.formatIso(at(24 * 60 * MINUTE_MS)),
  guestName: "Sam",
  messages: [
    {
      id: GuestMessageId.make("guest-message"),
      text: "Can you explain this change?",
      status: "pending" as const,
      submittedAt: DateTime.formatIso(at()),
    },
  ],
};

function records(
  usage: { readonly usedTokens?: number; readonly cacheExpiresInMs?: number } = {},
): { -readonly [Key in keyof IdleCompactionRecords]: IdleCompactionRecords[Key] } {
  const messageId = MessageId.make("message-1");
  const nodeId = NodeId.make("root-node");
  return {
    thread: {
      id: threadId,
      projectId: ProjectId.make("project"),
      title: "Idle thread",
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
    runs: [
      {
        id: runId,
        threadId,
        ordinal: 1,
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId,
        userMessageId: messageId,
        rootNodeId: nodeId,
        activeAttemptId: null,
        status: "completed",
        requestedAt: at(-MINUTE_MS),
        startedAt: at(-MINUTE_MS),
        completedAt: at(),
        checkpointId: null,
        contextHandoffId: null,
      },
    ],
    messages: [
      {
        id: messageId,
        threadId,
        runId,
        nodeId,
        role: "user",
        text: "Explain this code",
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
          usedTokens: usage.usedTokens ?? 250_000,
          ...(usage.cacheExpiresInMs === undefined
            ? {}
            : { promptCacheExpiresAt: DateTime.formatIso(at(usage.cacheExpiresInMs)) }),
          updatedAt: DateTime.formatIso(at()),
        },
      },
    ],
    runtimeRequests: [],
    turnItems: [],
    contextTransfers: [],
  };
}

const codexInstanceId = ProviderInstanceId.make("codex");
const codexDriver = ProviderDriverKind.make("codex");
const codexSelection = { instanceId: codexInstanceId, model: "gpt-5.1-codex" };

function codexRecords() {
  const data = records({ usedTokens: 140_000 });
  data.thread = {
    ...data.thread,
    providerInstanceId: codexInstanceId,
    modelSelection: codexSelection,
  };
  data.runs = [
    { ...data.runs[0]!, providerInstanceId: codexInstanceId, modelSelection: codexSelection },
  ];
  data.providerThreads = [
    {
      ...data.providerThreads[0]!,
      driver: codexDriver,
      providerInstanceId: codexInstanceId,
      nativeThreadRef: { driver: codexDriver, nativeId: "native-thread", strength: "strong" },
    },
  ];
  return data;
}

describe("idleCompactionWindow", () => {
  it("skips unknown expiry, other providers, switched threads, compactions, and side chats", () => {
    const cache = { cacheExpiresInMs: 60 * MINUTE_MS };
    expect(idleCompactionWindow(records({ ...cache, usedTokens: 1_000 }), NOW_MS)).toMatchObject({
      usedTokens: 1_000,
      settled: false,
    });
    const settled = records(cache);
    settled.thread = { ...settled.thread, settledOverride: "settled", settledAt: at() };
    expect(idleCompactionWindow(settled, NOW_MS)?.settled).toBe(true);
    expect(idleCompactionWindow(records(), NOW_MS)).toBeNull();
    const codex = records(cache);
    codex.providerThreads = [
      { ...codex.providerThreads[0]!, driver: ProviderDriverKind.make("codex") },
    ];
    expect(idleCompactionWindow(codex, NOW_MS)).toBeNull();
    const switched = records(cache);
    switched.thread = { ...switched.thread, providerInstanceId: ProviderInstanceId.make("codex") };
    expect(idleCompactionWindow(switched, NOW_MS)).toBeNull();
    const compacted = records(cache);
    compacted.messages = [{ ...compacted.messages[0]!, text: "/compact" }];
    expect(idleCompactionWindow(compacted, NOW_MS)).toBeNull();
    const steered = records(cache);
    steered.runs = [
      ...steered.runs,
      {
        ...steered.runs[0]!,
        id: RunId.make("run-2"),
        ordinal: 2,
        userMessageId: MessageId.make("message-2"),
        status: "cancelled",
        startedAt: null,
      },
    ];
    expect(idleCompactionWindow(steered, NOW_MS)?.runId).toBe(runId);
    // A turn Claude itself reported as cancelled did run, so it stays the latest.
    steered.runs = steered.runs.map((run) => ({ ...run, startedAt: at(-MINUTE_MS) }));
    expect(idleCompactionWindow(steered, NOW_MS)).toBeNull();
    // A stopped turn leaves the cache as warm as a finished one; a failed one may have none.
    const stopped = records(cache);
    stopped.runs = stopped.runs.map((run) => ({ ...run, status: "interrupted" as const }));
    expect(idleCompactionWindow(stopped, NOW_MS)?.runId).toBe(runId);
    stopped.runs = stopped.runs.map((run) => ({ ...run, status: "failed" as const }));
    expect(idleCompactionWindow(stopped, NOW_MS)).toBeNull();
    const archived = records(cache);
    archived.thread = { ...archived.thread, archivedAt: at() };
    expect(idleCompactionWindow(archived, NOW_MS)).toBeNull();
    const sideChat = records(cache);
    expect(idleCompactionWindow(sideChat, NOW_MS)).not.toBeNull();
    sideChat.thread = {
      ...sideChat.thread,
      lineage: { ...sideChat.thread.lineage, relationshipToParent: "fork", sideChat: true },
    };
    expect(idleCompactionWindow(sideChat, NOW_MS)).toBeNull();
    const workflowStep = records(cache);
    workflowStep.thread = {
      ...workflowStep.thread,
      lineage: { ...workflowStep.thread.lineage, workflowStep: true },
    };
    expect(idleCompactionWindow(workflowStep, NOW_MS)).toBeNull();
    // A delegated task is a subagent with its own Claude session, resumed by later messages.
    const delegated = records(cache);
    delegated.thread = {
      ...delegated.thread,
      lineage: {
        rootThreadId: ThreadId.make("parent"),
        parentThreadId: ThreadId.make("parent"),
        relationshipToParent: "subagent",
      },
    };
    // One its parent never resumed is done, so it compacts only in the settled tier.
    expect(idleCompactionWindow(delegated, NOW_MS)).toMatchObject({ runId, settled: true });
    const resumed = { ...delegated, runs: delegated.runs.map((run) => ({ ...run, ordinal: 2 })) };
    expect(idleCompactionWindow(resumed, NOW_MS)).toMatchObject({ runId, settled: false });
    // Waiting on its own subagent it has not reported, and a /compact would become its result.
    const reporting = {
      ...resumed,
      providerThreads: [
        {
          ...resumed.providerThreads[0]!,
          pendingBackgroundTasks: [{ taskId: "task-1", kind: "subagent" as const }],
        },
      ],
    };
    expect(idleCompactionWindow(reporting, NOW_MS)).toBeNull();
    // A native subagent has no session of its own to compact.
    delegated.thread = { ...delegated.thread, activeProviderThreadId: null };
    expect(idleCompactionWindow(delegated, NOW_MS)).toBeNull();
  });

  it("resolves the scope from the mode and the thread's own setting", () => {
    expect(idleCompactionScope("beforeCacheExpires", null)).toBe("tiers");
    expect(idleCompactionScope("beforeCacheExpires", undefined)).toBe("tiers");
    expect(idleCompactionScope("onReturn", null)).toBeNull();
    expect(idleCompactionScope("onReturn", true)).toBe("forced");
    expect(idleCompactionScope("beforeCacheExpires", false)).toBeNull();
    expect(idleCompactionScope("off", true)).toBeNull();
    expect(idleCompactionScope("beforeCacheExpires", null, true)).toBe("forced");
    expect(idleCompactionScope("onReturn", null, true)).toBe("forced");
    expect(idleCompactionScope("beforeCacheExpires", false, true)).toBeNull();
    expect(idleCompactionScope("off", null, true)).toBeNull();
  });

  it.effect("asks for the account's plan only where Pro and Max break-evens disagree", () =>
    Effect.gen(function* () {
      let planReads = 0;
      const compacts = (usedTokens: number, plan: "pro" | "max") =>
        idleCompactionCompactsByPlan(
          "tiers",
          DEFAULT_SERVER_SETTINGS,
          { usedTokens, settled: false, hasWakeSignal: false },
          Effect.succeed(false),
          Effect.sync(() => {
            planReads++;
            return plan;
          }),
        );
      // Open threads break even from 168K on Pro and 308K on Max.
      expect(yield* compacts(200_000, "pro")).toBe(true);
      expect(yield* compacts(200_000, "max")).toBe(false);
      expect(planReads).toBe(2);
      expect(yield* compacts(320_000, "max")).toBe(true);
      expect(yield* compacts(100_000, "pro")).toBe(false);
      expect(planReads).toBe(2);
    }),
  );

  it("keeps a one-shot mark until a run starts after it", () => {
    const { runs } = records();
    const iso = (offset: number) => DateTime.formatIso(at(offset));
    expect(compactOnceApplies(null, runs)).toBe(false);
    // Set during the run it follows.
    expect(compactOnceApplies(iso(-MINUTE_MS / 2), runs)).toBe(true);
    // A reply, a queued message, or the compaction started after it.
    expect(compactOnceApplies(iso(-2 * MINUTE_MS), runs)).toBe(false);
    // A removed queued message never started.
    expect(compactOnceApplies(iso(-2 * MINUTE_MS), [{ ...runs[0]!, startedAt: null }])).toBe(true);
  });

  it.each([
    { name: "nothing will wake it", waits: {}, compacts: false },
    { name: "an issue watch", waits: { issueWatch: true }, compacts: true },
    {
      name: "a PR watch after its checks finish",
      waits: { pullRequestWatch: true },
      compacts: true,
    },
    { name: "a pending guest message", waits: { guest: "pending" }, compacts: true },
    { name: "a dismissed guest message", waits: { guest: "dismissed" }, compacts: false },
    { name: "an awaited subagent", waits: { task: "subagent" }, compacts: true },
    { name: "only an unawaited command", waits: { task: "command" }, compacts: false },
    { name: "a scheduled wake after expiry", waits: { scheduledInMs: 90 }, compacts: true },
    { name: "a scheduled wake before expiry", waits: { scheduledInMs: 30 }, compacts: false },
    { name: "a snooze when snoozed threads are off", waits: { snoozeInMs: 90 }, compacts: false },
    // A snooze's end starts no turn, so the thread compacts once it ends.
    {
      name: "a snooze ending before expiry when snoozed threads are off",
      waits: { snoozeInMs: 30 },
      compacts: true,
    },
    {
      name: "a snooze ending after compaction would start",
      waits: { snoozeInMs: 59 },
      compacts: false,
    },
    {
      name: "a snooze past expiry",
      waits: { snoozeInMs: 90, compactSnoozed: true },
      compacts: true,
    },
    {
      name: "a snooze ending before expiry",
      waits: { snoozeInMs: 30, compactSnoozed: true },
      compacts: true,
    },
  ] as const)("a thread with $name is waiting: $compacts", ({ waits, compacts }) => {
    const data = records({ cacheExpiresInMs: 60 * MINUTE_MS });
    if ("pullRequestWatch" in waits) {
      data.thread = {
        ...data.thread,
        pullRequests: [
          {
            host: "github.com",
            repository: "owner/repo",
            number: 1,
            url: "https://github.com/owner/repo/pull/1",
            linkedAt: DateTime.formatIso(at()),
            source: "agent",
            snapshot: null,
            stack: null,
            watch: {
              startedAt: DateTime.formatIso(at()),
              headSha: "sha",
              failedChecks: [],
              passed: true,
              passedChecks: ["CI"],
              remarksThrough: DateTime.formatIso(at()),
              remarkIds: [],
              conflicting: false,
              wakes: 0,
              checksPending: false,
            },
          },
        ],
      };
    }
    if ("guest" in waits) {
      data.thread = {
        ...data.thread,
        guestShare: {
          ...guestShare,
          messages: [{ ...guestShare.messages[0]!, status: waits.guest }],
        },
      };
    }
    if ("issueWatch" in waits) {
      data.thread = {
        ...data.thread,
        issueWatches: [
          {
            host: "github.com",
            repository: "owner/repo",
            number: 1,
            url: "https://github.com/owner/repo/issues/1",
            startedAt: DateTime.formatIso(at()),
            commentsThrough: DateTime.formatIso(at()),
            commentIds: [],
            wakes: 0,
          },
        ],
      };
    }
    if ("task" in waits) {
      data.providerThreads = [
        {
          ...data.providerThreads[0]!,
          pendingBackgroundTasks: [{ taskId: "task-1", kind: waits.task }],
        },
      ];
    }
    if ("snoozeInMs" in waits) {
      data.thread = { ...data.thread, snoozedUntil: at(waits.snoozeInMs * MINUTE_MS) };
    }
    const policy: IdleCompactionPolicy = {
      compactSnoozed: "compactSnoozed" in waits,
      scheduledWakesMs: "scheduledInMs" in waits ? [NOW_MS + waits.scheduledInMs * MINUTE_MS] : [],
    };
    expect(idleCompactionWindow(data, NOW_MS, policy)?.hasWakeSignal ?? false).toBe(compacts);
  });

  it.each([
    { kind: "user_input", responseCapability: { type: "message" }, compacts: true },
    {
      kind: "user_input",
      responseCapability: { type: "live", providerSessionId: ProviderSessionId.make("session") },
      compacts: false,
    },
    {
      kind: "command",
      responseCapability: { type: "not_resumable", reason: "Provider disconnected" },
      compacts: false,
    },
  ] as const)("holds only blocking requests: $kind/$responseCapability.type", (test) => {
    const data = records({ cacheExpiresInMs: 10 * MINUTE_MS });
    data.runtimeRequests = [
      {
        id: RuntimeRequestId.make("request"),
        nodeId: NodeId.make("request-node"),
        providerTurnId: null,
        nativeRequestRef: null,
        kind: test.kind,
        status: "pending",
        responseCapability: test.responseCapability,
        createdAt: at(),
        resolvedAt: null,
      },
    ];
    const window = idleCompactionWindow(data, NOW_MS);
    expect(window !== null).toBe(test.compacts);
    expect(window?.hasWakeSignal ?? false).toBe(test.compacts);
    expect(
      idleCompactionWindow(data, NOW_MS, {
        compactSnoozed: false,
        scheduledWakesMs: [NOW_MS + MINUTE_MS],
      }),
    ).toBeNull();
  });

  it("still compacts while a delegated child thread runs on its own", () => {
    const delegating = records({ cacheExpiresInMs: 60 * MINUTE_MS });
    delegating.turnItems = [
      {
        id: TurnItemId.make("delegate-item"),
        threadId,
        runId,
        nodeId: NodeId.make("delegate-node"),
        providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "running",
        title: "Implement the feature",
        startedAt: at(-MINUTE_MS),
        completedAt: null,
        updatedAt: at(-MINUTE_MS),
        type: "subagent",
        subagentId: NodeId.make("delegate-node"),
        origin: "app_owned",
        driver: ProviderDriverKind.make("codex"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        childThreadId: ThreadId.make("delegate-child"),
        prompt: "Implement the feature",
        result: null,
      },
    ];
    expect(idleCompactionWindow(delegating, NOW_MS)?.runId).toBe(runId);
  });
});

const noScheduledTasks = Layer.mock(ScheduledTaskService)({
  list: () => Effect.succeed({ tasks: [] }),
  subscribeList: () => Stream.empty,
});

describe("IdleCompactionService", () => {
  it.effect.each([
    { mode: "onReturn", reads: 0 },
    { mode: "off", reads: 0 },
    { mode: "beforeCacheExpires", reads: 1 },
    { mode: "beforeCacheExpires", override: "off", reads: 0 },
    { mode: "onReturn", override: "beforeCacheExpires", reads: 1 },
    { mode: "beforeCacheExpires", projectDisabled: true, reads: 0 },
    { mode: "beforeCacheExpires", enabled: false, reads: 0 },
    { mode: "beforeCacheExpires", driver: "codex", instance: "codex", reads: 0 },
    { mode: "beforeCacheExpires", driver: "codex", instance: "custom-codex", reads: 0 },
    { mode: "beforeCacheExpires", driver: "claudeAgent", instance: "custom-claude", reads: 1 },
    { mode: "beforeCacheExpires", unconfigured: true, reads: 1 },
    // Reuse tiers: open threads compact from 150K, waiting from 60K, settled from 300K (as set here).
    { mode: "beforeCacheExpires", open: false, reads: 1, dispatches: 0 },
    { mode: "beforeCacheExpires", open: false, projectedWait: true, reads: 1, waitReads: 1 },
    { mode: "beforeCacheExpires", usedTokens: 126_067, reads: 1, dispatches: 0, waitReads: 1 },
    { mode: "beforeCacheExpires", usedTokens: 50_000, reads: 1, dispatches: 0, waitReads: 0 },
    {
      mode: "beforeCacheExpires",
      projectedWait: true,
      usedTokens: 126_067,
      reads: 1,
      waitReads: 1,
    },
    {
      mode: "beforeCacheExpires",
      projectedWait: true,
      waiting: false,
      reads: 1,
      dispatches: 0,
      waitReads: 1,
    },
    { mode: "beforeCacheExpires", openMinTokens: 300_000, reads: 1, dispatches: 0 },
    { mode: "beforeCacheExpires", settled: true, reads: 1, dispatches: 0 },
    { mode: "beforeCacheExpires", settled: true, usedTokens: 300_000, reads: 1, waitReads: 0 },
    { mode: "beforeCacheExpires", settled: true, projectedWait: true, reads: 1, waitReads: 1 },
    {
      mode: "beforeCacheExpires",
      settled: true,
      settledTier: false,
      usedTokens: 300_000,
      reads: 1,
      dispatches: 0,
    },
    { mode: "beforeCacheExpires", waiting: false, open: false, settledTier: false, reads: 0 },
    {
      mode: "beforeCacheExpires",
      waiting: false,
      open: false,
      settledTier: false,
      threadOverride: true,
      reads: 1,
    },
    {
      mode: "beforeCacheExpires",
      threadOverride: true,
      usedTokens: 50_000,
      reads: 1,
      dispatches: 0,
    },
    { mode: "beforeCacheExpires", open: false, threadOverride: true, reads: 1, waitReads: 0 },
    { mode: "onReturn", threadOverride: true, reads: 1 },
    { mode: "beforeCacheExpires", threadOverride: false, reads: 0 },
    { mode: "off", threadOverride: true, reads: 0 },
    { mode: "beforeCacheExpires", open: false, compactOnce: "set", reads: 1 },
    { mode: "onReturn", compactOnce: "set", reads: 1 },
    { mode: "beforeCacheExpires", open: false, compactOnce: "stale", reads: 1, dispatches: 0 },
    { mode: "beforeCacheExpires", threadOverride: false, compactOnce: "set", reads: 0 },
    { mode: "off", compactOnce: "set", reads: 0 },
  ] as const)(
    "loads history only for eligible idle compaction: $mode/$override/$enabled/$projectDisabled/$instance/$unconfigured/$threadOverride/$compactOnce/$usedTokens/$settled/$waiting/$open/$settledTier/$openMinTokens",
    (scenario) => {
      const test = {
        override: "default",
        enabled: true,
        projectDisabled: false,
        threadOverride: null,
        settled: false,
        waiting: true,
        open: true,
        settledTier: true,
        ...scenario,
      } as const;
      return Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(NOW_MS);
          const selectedInstance = ProviderInstanceId.make(
            "instance" in test ? test.instance : "claudeAgent",
          );
          const driver = ProviderDriverKind.make("driver" in test ? test.driver : "claudeAgent");
          const base = records({
            cacheExpiresInMs: 2 * MINUTE_MS,
            ...("usedTokens" in test ? { usedTokens: test.usedTokens } : {}),
          });
          const data: OrchestrationV2ThreadProjection = {
            ...base,
            thread: {
              ...base.thread,
              providerInstanceId: selectedInstance,
              modelSelection: { ...base.thread.modelSelection, instanceId: selectedInstance },
              compactBeforeCacheExpires: test.threadOverride,
              ...(test.settled ? { settledOverride: "settled" as const, settledAt: at() } : {}),
              // The run started a minute ago; a stale mark predates it.
              ...("compactOnce" in test
                ? {
                    compactOnceRequestedAt: DateTime.formatIso(
                      at(test.compactOnce === "set" ? -MINUTE_MS / 2 : -2 * MINUTE_MS),
                    ),
                  }
                : {}),
            },
            runs: base.runs.map((run) => ({
              ...run,
              providerInstanceId: selectedInstance,
              modelSelection: { ...run.modelSelection, instanceId: selectedInstance },
            })),
            providerThreads: base.providerThreads.map((thread) => ({
              ...thread,
              driver,
              providerInstanceId: selectedInstance,
            })),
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
          };
          let historyReads = 0;
          let waitReads = 0;
          let dispatches = 0;
          const done = yield* Deferred.make<void>();
          const tracer = Tracer.make({
            span(options) {
              const span = new Tracer.NativeSpan(options);
              const end = span.end.bind(span);
              span.end = (...args) => {
                end(...args);
                if (span.name === "IdleCompactionService.compactWhenDue")
                  Deferred.doneUnsafe(done, Effect.void);
              };
              return span;
            },
          });
          const dependencies = Layer.mergeAll(
            noScheduledTasks,
            Layer.mock(Orchestrator.OrchestratorV2)({
              streamDomainEvents: Stream.make({
                id: EventId.make("idle-completed"),
                type: "run.updated",
                threadId,
                runId,
                occurredAt: at(),
                payload: data.runs[0]!,
              }),
              dispatch: () =>
                Effect.sync(() => {
                  dispatches++;
                  return { sequence: 1, storedEvents: [] };
                }),
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getRecoveryThreadIds: () => Effect.succeed([]),
              getThread: () => Effect.succeed(data.thread),
              hasIdleCompactionWait: () =>
                Effect.sync(() => {
                  waitReads++;
                  return "projectedWait" in test;
                }),
              getThreadRecords: () =>
                Effect.sync(() => {
                  historyReads++;
                  return data;
                }),
            }),
            Layer.mock(ServerSettings.ServerSettingsService)({
              streamChanges: Stream.never,
              getSettings: Effect.succeed({
                ...DEFAULT_SERVER_SETTINGS,
                idleCompaction: test.mode,
                idleCompactionWaiting: { enabled: test.waiting, minTokens: 60_000 },
                idleCompactionOpen: {
                  enabled: test.open,
                  minTokens: "openMinTokens" in test ? test.openMinTokens : 150_000,
                },
                idleCompactionSettled: { enabled: test.settledTier, minTokens: 300_000 },
                providerInstances:
                  "unconfigured" in test
                    ? {}
                    : {
                        [selectedInstance]: {
                          driver,
                          enabled: test.enabled,
                          config: { idleCompaction: test.override },
                        },
                      },
                projectSettingsOverrides: test.projectDisabled
                  ? {
                      [data.thread.projectId]: {
                        providerInstances: { [selectedInstance]: { enabled: false } },
                      },
                    }
                  : {},
              }),
            }),
          );
          yield* Effect.gen(function* () {
            const service = yield* IdleCompactionService.make;
            yield* service.start();
            yield* Deferred.await(done);
          }).pipe(Effect.provide(dependencies), Effect.withTracer(tracer));
          expect(historyReads).toBe(test.reads);
          expect(dispatches).toBe("dispatches" in test ? test.dispatches : test.reads);
          if ("waitReads" in test) expect(waitReads).toBe(test.waitReads);
        }),
      );
    },
  );

  it("requires a Codex thread opt-in even with a saved provider-wide setting", () => {
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      providerInstances: {
        [codexInstanceId]: { driver: codexDriver, config: { idleCompactionEnabled: true } },
      },
    };
    const { thread } = codexRecords();
    expect(codexIdleCompactionPolicy(settings, thread)).toBeNull();
    expect(codexIdleCompactionPolicy(settings, { ...thread, compactAfterIdle: "once" })).toEqual({
      delayMs: 20 * MINUTE_MS,
      minTokens: 120_000,
    });
  });

  it.effect.each(["completed", "interrupted"] as const)(
    "starts the opted-in Codex idle period after pending work ends for a run marked %s",
    (status) =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(NOW_MS);
          const data = codexRecords();
          data.runs = [{ ...data.runs[0]!, status }];
          data.thread = {
            ...data.thread,
            compactAfterIdle: "once",
            issueWatches: [
              {
                host: "github.com",
                repository: "owner/repo",
                number: 1,
                url: "https://github.com/owner/repo/issues/1",
                startedAt: DateTime.formatIso(at()),
                commentsThrough: DateTime.formatIso(at()),
                commentIds: [],
                wakes: 0,
              },
            ],
          };
          data.providerThreads = [
            {
              ...data.providerThreads[0]!,
              pendingBackgroundTasks: [{ taskId: "child-task", kind: "subagent" }],
            },
          ];
          const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
          yield* Queue.offer(events, {
            id: EventId.make("codex-completed"),
            type: "run.updated",
            threadId,
            runId,
            occurredAt: at(),
            payload: data.runs[0]!,
          });
          const commands: Array<{
            readonly text: string;
            readonly idleSinceMs?: number | undefined;
          }> = [];
          const dependencies = Layer.mergeAll(
            noScheduledTasks,
            Layer.mock(Orchestrator.OrchestratorV2)({
              streamDomainEvents: Stream.fromQueue(events),
              dispatch: (command) =>
                Effect.sync(() => {
                  if (command.type === "message.dispatch") commands.push(command);
                  return { sequence: 1, storedEvents: [] };
                }),
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getRecoveryThreadIds: () => Effect.succeed([]),
              getThread: () => Effect.succeed(data.thread),
              getThreadRecords: () =>
                Effect.succeed({
                  ...data,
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
                }),
            }),
            Layer.mock(ServerSettings.ServerSettingsService)({
              streamChanges: Stream.never,
              getSettings: Effect.succeed({
                ...DEFAULT_SERVER_SETTINGS,
                providerInstances: {
                  [codexInstanceId]: {
                    driver: codexDriver,
                    config: {
                      idleCompactionMinutes: 12,
                      idleCompactionMinTokens: 130_000,
                    },
                  },
                },
              }),
            }),
          );
          yield* Effect.gen(function* () {
            const service = yield* IdleCompactionService.make;
            yield* service.start();
            yield* TestClock.adjust(Duration.minutes(30));
            expect(commands).toEqual([]);
            data.providerThreads = [{ ...data.providerThreads[0]!, pendingBackgroundTasks: [] }];
            yield* Queue.offer(events, {
              id: EventId.make("codex-work-completed"),
              type: "provider-thread.updated",
              threadId,
              occurredAt: at(30 * MINUTE_MS),
              payload: data.providerThreads[0]!,
            });
            yield* TestClock.adjust(Duration.minutes(11));
            expect(commands).toEqual([]);
            yield* TestClock.adjust(Duration.minutes(1));
            expect(commands).toMatchObject([
              { text: "/compact", idleSinceMs: NOW_MS + 30 * MINUTE_MS },
            ]);
          }).pipe(Effect.provide(dependencies));
        }),
      ),
  );

  // Returns what the service dispatched once the compaction window opens.
  const serviceDispatches = (
    events: Stream.Stream<OrchestrationV2DomainEvent>,
    scheduledTasks: Layer.Layer<ScheduledTaskService> = noScheduledTasks,
    beforeRead: () => Effect.Effect<void> = () => Effect.void,
    thread: IdleCompactionRecords["thread"] = {
      ...records().thread,
      snoozedUntil: at(90 * MINUTE_MS),
    },
    recentThreadIds: ReadonlyArray<ThreadId> = [],
    settingsOverrides: Partial<ServerSettings.ServerSettingsService["Service"]> = {},
  ) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const base = records({ cacheExpiresInMs: 10 * MINUTE_MS });
      const data: OrchestrationV2ThreadProjection = {
        ...base,
        thread,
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
      };
      const dispatched: Array<string> = [];
      const dependencies = Layer.mergeAll(
        scheduledTasks,
        Layer.mock(Orchestrator.OrchestratorV2)({
          streamDomainEvents: events,
          dispatch: (command) =>
            Effect.sync(() => {
              dispatched.push(command.commandId);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRecoveryThreadIds: (kind) =>
            Effect.succeed(kind === "idle-compactions" ? recentThreadIds : []),
          getThread: () => Effect.succeed(data.thread),
          hasIdleCompactionWait: () => Effect.succeed(false),
          getThreadRecords: (_threadId, _keys, options) =>
            beforeRead().pipe(
              Effect.as({
                ...data,
                messages: data.messages.filter(
                  (message) =>
                    message.runId !== null &&
                    (options?.messageRunIds ?? []).includes(message.runId),
                ),
              }),
            ),
        }),
        Layer.mock(ServerSettings.ServerSettingsService)({
          streamChanges: Stream.never,
          // Only waiting threads compact, so each dispatch needs the wake under test.
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            idleCompaction: "beforeCacheExpires",
            idleCompactionOpen: { enabled: false, minTokens: 150_000 },
            idleCompactionSettled: { enabled: false, minTokens: 300_000 },
          }),
          ...settingsOverrides,
        }),
      );
      yield* Effect.gen(function* () {
        const service = yield* IdleCompactionService.make;
        yield* service.start();
        yield* TestClock.adjust(9 * MINUTE_MS);
      }).pipe(Effect.provide(dependencies));
      return dispatched;
    });

  // Timers live in memory, so a restart must arm them again for caches that are still warm.
  it.effect("arms waiting compaction at start for a thread that completed before it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const dispatched = yield* serviceDispatches(
          Stream.empty,
          noScheduledTasks,
          () => Effect.void,
          undefined,
          [threadId],
        );
        expect(dispatched).toEqual(["server:idle-compact:idle-thread:run-1"]);
        expect(yield* serviceDispatches(Stream.empty)).toEqual([]);
      }),
    ),
  );

  it.effect.each(["thread.snoozed", "thread.unsettled"] as const)(
    "arms waiting compaction on %s after its run completed",
    (type) =>
      Effect.scoped(
        Effect.gen(function* () {
          const base = records();
          const dispatched = yield* serviceDispatches(
            Stream.make({
              id: EventId.make(type),
              type,
              threadId,
              occurredAt: at(),
              payload: { ...base.thread, snoozedUntil: at(90 * MINUTE_MS) },
            }),
          );
          expect(dispatched).toEqual(["server:idle-compact:idle-thread:run-1"]);
        }),
      ),
  );

  // A queued run or a blocking request held the check; nothing else rearms it once it goes.
  it.effect.each(["queued run cancelled", "request resolved"] as const)(
    "arms waiting compaction when a %s after the run completed",
    (change) =>
      Effect.scoped(
        Effect.gen(function* () {
          const base = records();
          const event: OrchestrationV2DomainEvent =
            change === "queued run cancelled"
              ? {
                  id: EventId.make("queued-cancelled"),
                  type: "run.updated",
                  threadId,
                  runId: RunId.make("run-2"),
                  occurredAt: at(),
                  payload: {
                    ...base.runs[0]!,
                    id: RunId.make("run-2"),
                    ordinal: 2,
                    status: "cancelled",
                  },
                }
              : {
                  id: EventId.make("request-resolved"),
                  type: "runtime-request.updated",
                  threadId,
                  occurredAt: at(),
                  payload: {
                    id: RuntimeRequestId.make("request"),
                    nodeId: NodeId.make("request-node"),
                    providerTurnId: null,
                    nativeRequestRef: null,
                    kind: "command",
                    status: "resolved",
                    responseCapability: {
                      type: "live",
                      providerSessionId: ProviderSessionId.make("session"),
                    },
                    createdAt: at(),
                    resolvedAt: at(),
                  },
                };
          expect(yield* serviceDispatches(Stream.make(event))).toEqual([
            "server:idle-compact:idle-thread:run-1",
          ]);
        }),
      ),
  );

  it.effect("arms waiting compaction when a guest submits after the run completed", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = { ...records().thread, guestShare };
        const dispatched = yield* serviceDispatches(
          Stream.make({
            id: EventId.make("guest-submission"),
            type: "thread.guest-share-updated",
            threadId,
            occurredAt: at(),
            payload: thread,
          }),
          noScheduledTasks,
          () => Effect.void,
          thread,
        );
        expect(dispatched).toEqual(["server:idle-compact:idle-thread:run-1"]);
      }),
    ),
  );

  it.effect("replaces an in-flight check when another wake arrives", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const firstRead = yield* Deferred.make<void>();
        const base = records();
        const event = {
          id: EventId.make("snoozed"),
          type: "thread.snoozed" as const,
          threadId,
          occurredAt: at(),
          payload: { ...base.thread, snoozedUntil: at(90 * MINUTE_MS) },
        };
        let reads = 0;
        const dispatched = yield* serviceDispatches(
          Stream.concat(
            Stream.make(event),
            Stream.fromEffect(Deferred.await(firstRead).pipe(Effect.as(event))),
          ),
          noScheduledTasks,
          () =>
            ++reads === 1
              ? Deferred.succeed(firstRead, undefined).pipe(Effect.andThen(Effect.never))
              : Effect.void,
        );
        expect(dispatched).toEqual(["server:idle-compact:idle-thread:run-1"]);
      }),
    ),
  );

  const intervalTask: ScheduledTask = {
    id: ScheduledTaskId.make("task-1"),
    title: "Check CI",
    prompt: "Check CI",
    enabled: true,
    schedule: { type: "interval", everyMs: 5 * MINUTE_MS },
    projectId: ProjectId.make("project"),
    threadId,
    workspaceStrategy: { type: "root" },
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    createdBy: "agent",
    creationSource: "mcp",
    createdAt: DateTime.formatIso(at()),
    updatedAt: DateTime.formatIso(at()),
    nextRunAt: DateTime.formatIso(at(5 * MINUTE_MS)),
    lastRunAt: null,
    lastRunStatus: "never",
    lastRunError: null,
    runCount: 0,
  };

  it.effect.each([
    "deleted",
    "retargeted",
    "alias retargeted",
    "rapid alias retargets",
    "subscription failed",
  ] as const)("rechecks a task's former thread when %s", (change) =>
    Effect.scoped(
      Effect.gen(function* () {
        // An earlier scheduled wake suppresses compaction until the task moves or disappears.
        const deletedAtMs = NOW_MS + MINUTE_MS;
        const rapid = change === "rapid alias retargets";
        const useAlias = change === "alias retargeted" || rapid;
        const alias = ThreadId.make("@wake");
        const otherThread = ThreadId.make("other-thread");
        const settingsNow = Clock.currentTimeMillis.pipe(
          Effect.map((nowMs) => ({
            ...DEFAULT_SERVER_SETTINGS,
            idleCompaction: "beforeCacheExpires" as const,
            idleCompactionOpen: { enabled: false, minTokens: 150_000 },
            idleCompactionSettled: { enabled: false, minTokens: 300_000 },
            threadAliases: { [alias]: nowMs < deletedAtMs ? threadId : otherThread },
          })),
        );
        const tasksNow = Clock.currentTimeMillis.pipe(
          Effect.map((nowMs) => ({
            tasks: useAlias
              ? [{ ...intervalTask, threadId: alias }]
              : nowMs < deletedAtMs
                ? [intervalTask]
                : change === "retargeted"
                  ? [{ ...intervalTask, threadId: ThreadId.make("other-thread") }]
                  : [],
          })),
        );
        const dispatched = yield* serviceDispatches(
          rapid
            ? Stream.make({
                id: EventId.make("check-before-alias-stream-catches-up"),
                type: "thread.snoozed" as const,
                threadId,
                occurredAt: at(),
                payload: { ...records().thread, snoozedUntil: at(90 * MINUTE_MS) },
              })
            : Stream.empty,
          Layer.mock(ScheduledTaskService)({
            list: () => tasksNow,
            subscribeList: () =>
              rapid
                ? Stream.never
                : useAlias
                  ? Stream.fromEffect(tasksNow).pipe(Stream.concat(Stream.never))
                  : Stream.concat(
                      Stream.fromEffect(tasksNow),
                      Stream.fromEffect(
                        Effect.sleep(Duration.minutes(1)).pipe(
                          Effect.andThen(
                            change === "subscription failed"
                              ? Effect.fail(new ScheduledTaskError({ message: "database locked" }))
                              : tasksNow,
                          ),
                        ),
                      ),
                    ).pipe(Stream.concat(Stream.never)),
          }),
          undefined,
          undefined,
          undefined,
          useAlias
            ? {
                getSettings: settingsNow,
                streamChanges: Stream.fromEffect(
                  Effect.sleep(Duration.minutes(1)).pipe(
                    Effect.andThen(settingsNow),
                    Effect.map((current) =>
                      rapid ? { ...current, threadAliases: { [alias]: threadId } } : current,
                    ),
                  ),
                ),
              }
            : undefined,
        );
        expect(dispatched).toEqual(["server:idle-compact:idle-thread:run-1"]);
      }),
    ),
  );

  it.effect.each(["enabled", "disabled", "blocked", "other thread", "earlier task"] as const)(
    "only counts a webhook that can wake the thread: %s",
    (status) =>
      Effect.scoped(
        Effect.gen(function* () {
          const webhook: ScheduledTask = {
            ...intervalTask,
            schedule: { type: "webhook", signature: null },
            nextRunAt: null,
            enabled: status !== "disabled",
            ...(status === "blocked" ? { blockedByPolicy: "Disabled by policy" } : {}),
            threadId: status === "other thread" ? ThreadId.make("other") : threadId,
          };
          const base = records();
          const tasks = status === "earlier task" ? [webhook, intervalTask] : [webhook];
          const dispatched = yield* serviceDispatches(
            Stream.make({
              id: EventId.make("completed-for-webhook"),
              type: "run.updated",
              threadId,
              runId,
              occurredAt: at(),
              payload: base.runs[0]!,
            }),
            Layer.mock(ScheduledTaskService)({
              list: () => Effect.succeed({ tasks }),
              subscribeList: () => Stream.empty,
            }),
            () => Effect.void,
            base.thread,
          );
          expect(dispatched).toEqual(
            status === "enabled" ? ["server:idle-compact:idle-thread:run-1"] : [],
          );
        }),
      ),
  );

  it.effect("keeps the latest run's compaction when an earlier run reports completed again", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const base = records({ cacheExpiresInMs: 10 * MINUTE_MS });
        const laterRunId = RunId.make("run-2");
        const laterMessageId = MessageId.make("message-2");
        const earlierRun = base.runs[0]!;
        const laterRun = {
          ...earlierRun,
          id: laterRunId,
          ordinal: 2,
          userMessageId: laterMessageId,
        };
        const cancelledRun = {
          ...earlierRun,
          id: RunId.make("run-3"),
          ordinal: 3,
          userMessageId: MessageId.make("message-3"),
          status: "cancelled" as const,
          startedAt: null,
        };
        const data: OrchestrationV2ThreadProjection = {
          ...base,
          runs: [earlierRun, laterRun, cancelledRun],
          messages: [
            ...base.messages,
            { ...base.messages[0]!, id: laterMessageId, runId: laterRunId, text: "Keep going" },
          ],
          providerThreads: [{ ...base.providerThreads[0]!, lastRunOrdinal: 2 }],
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
        };
        const completed = (run: typeof earlierRun) => ({
          id: EventId.make(`completed-${run.id}`),
          type: "run.updated" as const,
          threadId,
          runId: run.id,
          occurredAt: at(),
          payload: run,
        });
        const dispatched: Array<string> = [];
        const streamDone = yield* Deferred.make<void>();
        const dependencies = Layer.mergeAll(
          noScheduledTasks,
          Layer.mock(Orchestrator.OrchestratorV2)({
            // A delegated completion on the earlier run lands after the later run completed.
            streamDomainEvents: Stream.make(completed(laterRun), completed(earlierRun)).pipe(
              Stream.ensuring(Deferred.succeed(streamDone, undefined)),
            ),
            dispatch: (command) =>
              Effect.sync(() => {
                dispatched.push(command.commandId);
                return { sequence: 1, storedEvents: [] };
              }),
          }),
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getRecoveryThreadIds: () => Effect.succeed([]),
            getThread: () => Effect.succeed(data.thread),
            // The plans' tiers disagree at this size, so the Max decision asks.
            hasIdleCompactionWait: () => Effect.succeed(false),
            getThreadRecords: (_threadId, _keys, options) =>
              Effect.succeed({
                ...data,
                messages: data.messages.filter(
                  (message) =>
                    options?.messageRunIds === undefined ||
                    (message.runId !== null && options.messageRunIds.includes(message.runId)),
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
          yield* Deferred.await(streamDone);
          yield* TestClock.adjust(9 * MINUTE_MS);
        }).pipe(Effect.provide(dependencies));
        expect(dispatched).toEqual(["server:idle-compact:idle-thread:run-2"]);
      }),
    ),
  );
});
