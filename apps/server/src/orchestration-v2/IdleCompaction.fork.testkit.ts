import { layerTest } from "./ThreadStop.fork.testkit.ts";
import { describe, expect, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import {
  EventId,
  GuestMessageId,
  GuestShareId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  RunId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { type ScheduledTask, ScheduledTaskError } from "@t3tools/contracts/scheduledTask";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as Tracer from "effect/Tracer";
import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as BackgroundCompactionService from "./BackgroundCompactionService.ts";
import * as IdleCompactionService from "./IdleCompactionService.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as IdleWaitingThreads from "./IdleWaitingThreads.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  compactOnceApplies,
  idleCompactionScope,
  idleCompactionWindow,
  type IdleCompactionPolicy,
  type IdleCompactionRecords,
} from "./IdleCompaction.ts";

export function runIdleCompactionForkSuite({
  records,
  at,
  threadId,
  runId,
  NOW_MS,
  MINUTE_MS,
  modelSelection,
}: {
  records: (usage?: { usedTokens?: number; cacheExpiresInMs?: number }) => {
    -readonly [Key in keyof IdleCompactionRecords]: IdleCompactionRecords[Key];
  };
  modelSelection: { instanceId: ProviderInstanceId; model: string };
  at: (offset?: number) => DateTime.Utc;
  threadId: ThreadId;
  runId: RunId;
  NOW_MS: number;
  MINUTE_MS: number;
}) {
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
  const needsAttention = { reason: "Pick a plan", at: DateTime.formatIso(at()) };
  describe("idleCompactionWindow", () => {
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

    it("keeps a one-shot mark until a run starts after it", () => {
      const { runs } = records();
      const iso = (offset: number) => DateTime.formatIso(at(offset));
      expect(compactOnceApplies(null, runs)).toBe(false);
      // Set during the run it follows.
      expect(compactOnceApplies(iso(-MINUTE_MS / 2), runs)).toBe(true);
      // A reply, a queued message, or the compaction started after it.
      expect(compactOnceApplies(iso(-2 * MINUTE_MS), runs)).toBe(false);
      // A removed queued message never started.
      expect(compactOnceApplies(iso(-2 * MINUTE_MS), [{ ...runs[0]!, startedAt: null }])).toBe(
        true,
      );
    });

    it.each([
      { answers: ["Pushed.\n\n- **NOT DONE:** the release"], settled: false },
      { answers: ["**NOT DONE** - none of the hosts have been updated"], settled: false },
      { answers: ["The previous report said **NOT DONE**. All checks now pass."], settled: true },
      { answers: ["**NOT DONE:** the release", "Released."], settled: true },
      { answers: ["**NOT DONE** (unchanged): nothing"], settled: true },
      { answers: ["**NOT DONE:** None."], settled: true },
      { answers: ["**NOT DONE:** the release"], delegated: true, settled: true },
    ])("a settled thread ending with $answers stays settled: $settled", (test) => {
      const data = records({ cacheExpiresInMs: 60 * MINUTE_MS });
      data.thread = test.delegated
        ? {
            ...data.thread,
            lineage: { ...data.thread.lineage, relationshipToParent: "subagent" },
          }
        : { ...data.thread, settledOverride: "settled", settledAt: at() };
      data.messages = [
        ...data.messages,
        ...test.answers.map((text, index) => ({
          ...data.messages[0]!,
          id: MessageId.make(`answer-${index}`),
          role: "assistant" as const,
          text,
        })),
      ];
      expect(idleCompactionWindow(data, NOW_MS)?.settled).toBe(test.settled);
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
        scheduledWakesMs:
          "scheduledInMs" in waits ? [NOW_MS + waits.scheduledInMs * MINUTE_MS] : [],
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
  });
  describe("IdleCompactionService", () => {
    // Fork: the eligibility table covers the fork tiers, overrides and compact-once marks.
    // Its test bodies use `noScheduledTasks`, declared below in this block.
    it.effect.each([
      { mode: "onReturn", reads: 0 },
      { mode: "beforeCacheExpires", reads: 1 },
      { mode: "beforeCacheExpires", override: "off", reads: 0 },
      { mode: "beforeCacheExpires", projectDisabled: true, reads: 0 },
      { mode: "beforeCacheExpires", enabled: false, reads: 0 },
      {
        mode: "beforeCacheExpires",
        driver: "codex",
        instance: "codex",
        legacyCodexIdleOverride: true,
        reads: 0,
      },
      { mode: "beforeCacheExpires", driver: "codex", instance: "custom-codex", reads: 0 },
      { mode: "beforeCacheExpires", driver: "claudeAgent", instance: "custom-claude", reads: 1 },
      { mode: "beforeCacheExpires", unconfigured: true, reads: 1 },
      // Reuse tiers: open threads compact from 150K, waiting from 60K, settled from 300K (as set here).
      { mode: "beforeCacheExpires", open: false, reads: 1, dispatches: 0 },
      { mode: "beforeCacheExpires", open: false, projectedWait: true, reads: 1, waitReads: 1 },
      { mode: "beforeCacheExpires", usedTokens: 126_067, reads: 1, dispatches: 0, waitReads: 1 },
      {
        mode: "beforeCacheExpires",
        needsAttention: true,
        usedTokens: 126_067,
        reads: 1,
        waitReads: 0,
      },
      {
        mode: "beforeCacheExpires",
        needsAttention: true,
        usedTokens: 50_000,
        reads: 1,
        dispatches: 0,
      },
      { mode: "beforeCacheExpires", usedTokens: 50_000, reads: 1, dispatches: 0, waitReads: 0 },
      {
        mode: "beforeCacheExpires",
        model: "claude-opus-5-5",
        usedTokens: 143_500,
        reads: 1,
        waitReads: 0,
      },
      {
        mode: "beforeCacheExpires",
        model: "claude-fable-5-2",
        usedTokens: 143_500,
        reads: 1,
        dispatches: 0,
        waitReads: 1,
      },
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
      { mode: "beforeCacheExpires", settled: true, answer: "NOT DONE: the release", reads: 1 },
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
      "loads history only for eligible idle compaction: $mode/$override/$enabled/$projectDisabled/$instance/$unconfigured/$threadOverride/$compactOnce/$usedTokens/$settled/$waiting/$open/$settledTier/$openMinTokens/$model/$needsAttention/$answer",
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
                modelSelection: {
                  ...base.thread.modelSelection,
                  instanceId: selectedInstance,
                  ...("model" in test ? { model: test.model } : {}),
                },
                compactBeforeCacheExpires: test.threadOverride,
                ...("legacyCodexIdleOverride" in test ? { compactAfterIdle: true as const } : {}),
                ...("needsAttention" in test ? { needsAttention } : {}),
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
                // The run used the thread's model: a model switch alone has no warm cache.
                modelSelection: {
                  ...run.modelSelection,
                  instanceId: selectedInstance,
                  ...("model" in test ? { model: test.model } : {}),
                },
              })),
              providerThreads: base.providerThreads.map((thread) => ({
                ...thread,
                driver,
                providerInstanceId: selectedInstance,
              })),
              messages: [
                ...base.messages,
                ...("answer" in test
                  ? [
                      {
                        ...base.messages[0]!,
                        id: MessageId.make("answer"),
                        role: "assistant" as const,
                        text: test.answer,
                      },
                    ]
                  : []),
              ],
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
              Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({}),
              noScheduledTasks,
              BackgroundCompactionService.layer,
              Layer.mock(Orchestrator.OrchestratorV2)({
                hasUnsettledCheckpointCapture: () => Effect.succeed(false),
                domainEventsFromNow: () =>
                  Effect.succeed(
                    Stream.make({
                      id: EventId.make("idle-completed"),
                      type: "run.updated",
                      threadId,
                      runId,
                      occurredAt: at(),
                      payload: data.runs[0]!,
                    }),
                  ),
                dispatch: () =>
                  Effect.sync(() => {
                    dispatches++;
                    return { sequence: 1, storedEvents: [] };
                  }),
              }),
              Layer.mock(ProjectionStore.ProjectionStoreV2)({
                getRecoveryThreadIds: () => Effect.succeed([]),
                getThread: () => Effect.succeed(data.thread),
                getLastCompactionTokens: () => Effect.succeed(null),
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
                    ...("model" in test
                      ? {}
                      : { minTokens: "openMinTokens" in test ? test.openMinTokens : 150_000 }),
                  },
                  idleCompactionSettled: { enabled: test.settledTier, minTokens: 300_000 },
                  providerInstances:
                    "unconfigured" in test
                      ? {}
                      : {
                          [selectedInstance]: {
                            driver,
                            enabled: test.enabled,
                            config:
                              "legacyCodexIdleOverride" in test
                                ? { idleCompactionEnabled: true }
                                : { idleCompaction: test.override },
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

    const readOnly = () => Effect.die("Idle compaction must only read schedules");
    const taskLayer = (source: Pick<ScheduledTaskService["Service"], "list" | "subscribeList">) =>
      Layer.succeed(
        ScheduledTaskService,
        ScheduledTaskService.of({
          ...source,
          findByCreateCommand: readOnly,
          find: readOnly,
          findSettled: () => Effect.succeed(null),
          upsert: readOnly,
          setEnabled: readOnly,
          delete: readOnly,
          deleteForThread: readOnly,
          moveThreadTasks: readOnly,
          runNow: readOnly,
          rotateWebhookToken: readOnly,
          listWebhookDeliveries: readOnly,
          getWebhookDelivery: readOnly,
          testScript: readOnly,
          triggerWebhook: readOnly,
        }),
      );
    const noScheduledTasks = taskLayer({
      list: () => Effect.succeed({ tasks: [] }),
      subscribeList: () => Stream.empty,
    });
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
        const engine = yield* Orchestrator.OrchestratorV2;
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const settings = yield* ServerSettings.ServerSettingsService;
        const dependencies = Layer.mergeAll(
          scheduledTasks,
          Layer.succeed(Orchestrator.OrchestratorV2, {
            ...engine,
            domainEventsFromNow: () => Effect.succeed(events),
            dispatch: (command) =>
              Effect.sync(() => {
                dispatched.push(command.commandId);
                return { sequence: 1, storedEvents: [] };
              }),
          }),
          Layer.succeed(ProjectionStore.ProjectionStoreV2, {
            ...store,
            getRecoveryThreadIds: (kind) =>
              Effect.succeed(kind === "idle-compactions" ? recentThreadIds : []),
            getThread: () => Effect.succeed(data.thread),
            getLastCompactionTokens: () => Effect.succeed(null),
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
          Layer.succeed(ServerSettings.ServerSettingsService, {
            ...settings,
            streamChanges: Stream.never,
            // Only waiting threads compact, so each dispatch needs the wake under test.
            getSettings: Effect.succeed({
              ...DEFAULT_SERVER_SETTINGS,
              idleCompaction: "beforeCacheExpires" as const,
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
      }).pipe(Effect.provide(layerTest));
    const intervalTask: ScheduledTask = {
      id: ScheduledTaskId.make("task-1"),
      title: "Check CI",
      prompt: "Check CI",
      enabled: true,
      schedule: { type: "interval", everyMs: 5 * MINUTE_MS },
      projectId: ProjectId.make("project"),
      threadId,
      sendMode: "queue",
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

    it.effect.each(["kept", "cleared before the window"] as const)(
      "waits for the user while a mark set after the run completed is %s",
      (mark) =>
        Effect.scoped(
          Effect.gen(function* () {
            const thread = { ...records().thread, needsAttention };
            const dispatched = yield* serviceDispatches(
              Stream.make({
                id: EventId.make("marked"),
                type: "thread.metadata-updated",
                threadId,
                occurredAt: at(),
                payload: { ...thread },
              }),
              noScheduledTasks,
              () =>
                Effect.map(DateTime.now, (now) => {
                  // Time moves only once the first check has armed the timer.
                  if (mark !== "kept" && DateTime.toEpochMillis(now) > NOW_MS)
                    Object.assign(thread, { needsAttention: null });
                }),
              thread,
            );
            expect(dispatched).toEqual(
              mark === "kept" ? ["server:idle-compact:idle-thread:run-1"] : [],
            );
          }),
        ),
    );

    // Choosing an auto-settle behavior clears the mark, which can move the thread to the open tier.
    it.effect("rechecks a thread whose mark an auto-settle choice cleared", () =>
      Effect.scoped(
        Effect.gen(function* () {
          const thread = { ...records().thread, needsAttention: null };
          const dispatched = yield* serviceDispatches(
            Stream.make({
              id: EventId.make("auto-settle-set"),
              type: "thread.auto-settle-set",
              threadId,
              occurredAt: at(),
              payload: thread,
            }),
            noScheduledTasks,
            () => Effect.void,
            thread,
            [],
            {
              getSettings: Effect.succeed({
                ...DEFAULT_SERVER_SETTINGS,
                idleCompaction: "beforeCacheExpires" as const,
                idleCompactionWaiting: { enabled: false, minTokens: 60_000 },
                idleCompactionOpen: { enabled: true, minTokens: 150_000 },
              }),
            },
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

    it.effect.each([
      "deleted",
      "retargeted",
      "switched to fresh sessions",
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
                    : change === "switched to fresh sessions"
                      ? [{ ...intervalTask, threadMode: "fresh_session" as const }]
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
            taskLayer({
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
                                ? Effect.fail(
                                    new ScheduledTaskError({ message: "database locked" }),
                                  )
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

    it.effect.each([
      "enabled",
      "disabled",
      "blocked",
      "other thread",
      "fresh webhook",
      "earlier task",
      "earlier fresh task",
      "later fresh task only",
      "earlier script check only",
      "earlier gate check only",
      "earlier script check and earlier task",
    ] as const)("uses only tasks that can resume the thread for idle compaction: %s", (status) =>
      Effect.scoped(
        Effect.gen(function* () {
          const webhook: ScheduledTask = {
            ...intervalTask,
            schedule: { type: "webhook", signature: null },
            nextRunAt: null,
            enabled: status !== "disabled",
            ...(status === "fresh webhook" ? { threadMode: "fresh_session" } : {}),
            ...(status === "blocked" ? { blockedByPolicy: "Disabled by policy" } : {}),
            threadId: status === "other thread" ? ThreadId.make("other") : threadId,
          };
          const base = records();
          const freshTask = { ...intervalTask, threadMode: "fresh_session" as const };
          const scriptTask = {
            ...intervalTask,
            script: { source: "return ctx.skip()", state: null, lastCheck: null },
          };
          const checkTasks: Partial<Record<typeof status, ReadonlyArray<ScheduledTask>>> = {
            "earlier script check only": [scriptTask],
            "earlier gate check only": [{ ...intervalTask, gateScript: "test -f ready" }],
            "earlier script check and earlier task": [scriptTask, intervalTask],
          };
          const tasks =
            checkTasks[status] ??
            (status === "earlier task"
              ? [webhook, intervalTask]
              : status === "earlier fresh task"
                ? [webhook, freshTask]
                : status === "later fresh task only"
                  ? [{ ...freshTask, nextRunAt: DateTime.formatIso(at(15 * MINUTE_MS)) }]
                  : [webhook]);
          const dispatched = yield* serviceDispatches(
            Stream.make({
              id: EventId.make("completed-for-webhook"),
              type: "run.updated",
              threadId,
              runId,
              occurredAt: at(),
              payload: base.runs[0]!,
            }),
            taskLayer({
              list: () => Effect.succeed({ tasks }),
              subscribeList: () => Stream.empty,
            }),
            () => Effect.void,
            base.thread,
          );
          expect(dispatched).toEqual(
            status === "enabled" ||
              status === "earlier fresh task" ||
              status === "earlier script check only" ||
              status === "earlier gate check only"
              ? ["server:idle-compact:idle-thread:run-1"]
              : [],
          );
        }),
      ),
    );

    // Provider retention reuses the waiting tier whatever the compaction settings say.
    const isWaiting = (input: {
      readonly thread?: Partial<IdleCompactionRecords["thread"]>;
      readonly tasks?: ReadonlyArray<ScheduledTask>;
      readonly asyncWait?: boolean;
    }) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const base = records({ cacheExpiresInMs: 10 * MINUTE_MS });
        const thread = { ...base.thread, ...input.thread };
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
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const settings = yield* ServerSettings.ServerSettingsService;
        const engine = yield* Orchestrator.OrchestratorV2;
        const tasks = input.tasks ?? [];
        return yield* Effect.gen(function* () {
          const service = yield* IdleCompactionService.make;
          yield* service.start();
          return yield* (yield* IdleWaitingThreads.IdleWaitingThreads).isWaiting(threadId);
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              IdleWaitingThreads.layer,
              taskLayer({
                list: () => Effect.succeed({ tasks }),
                subscribeList: () => Stream.make({ tasks }),
              }),
              Layer.succeed(Orchestrator.OrchestratorV2, {
                ...engine,
                domainEventsFromNow: () => Effect.succeed(Stream.never),
              }),
              Layer.succeed(ProjectionStore.ProjectionStoreV2, {
                ...store,
                getRecoveryThreadIds: () => Effect.succeed([]),
                getThread: () => Effect.succeed(thread),
                getLastCompactionTokens: () => Effect.succeed(null),
                hasIdleCompactionWait: () => Effect.succeed(input.asyncWait === true),
                getThreadRecords: () => Effect.succeed(data),
              }),
              Layer.succeed(ServerSettings.ServerSettingsService, {
                ...settings,
                streamChanges: Stream.never,
                getSettings: Effect.succeed({
                  ...DEFAULT_SERVER_SETTINGS,
                  idleCompaction: "off" as const,
                  idleCompactionWaiting: { enabled: false, minTokens: 1_000_000 },
                  idleCompactionOpen: { enabled: false, minTokens: 1_000_000 },
                  idleCompactionSettled: { enabled: false, minTokens: 1_000_000 },
                }),
              }),
            ),
          ),
        );
      }).pipe(Effect.provide(layerTest));

    it.effect.each([
      { name: "an open thread", input: {}, waiting: false },
      { name: "a settled thread", input: { thread: { settledAt: at() } }, waiting: false },
      {
        name: "a settled snoozed thread",
        input: { thread: { settledAt: at(), snoozedUntil: at(90 * MINUTE_MS) } },
        waiting: true,
      },
      { name: "a thread with a guest message", input: { thread: { guestShare } }, waiting: true },
      { name: "a marked thread", input: { thread: { needsAttention } }, waiting: true },
      { name: "a thread with a bound schedule", input: { tasks: [intervalTask] }, waiting: true },
      {
        name: "a thread with a bound webhook",
        input: {
          tasks: [
            {
              ...intervalTask,
              schedule: { type: "webhook" as const, signature: null },
              nextRunAt: null,
            },
          ],
        },
        waiting: true,
      },
      {
        name: "a thread with a disabled schedule",
        input: { tasks: [{ ...intervalTask, enabled: false }] },
        waiting: false,
      },
      { name: "a thread still asked by a link", input: { asyncWait: true }, waiting: true },
    ])("classifies $name as waiting: $waiting, with compaction off", ({ input, waiting }) =>
      Effect.scoped(
        Effect.gen(function* () {
          expect(yield* isWaiting(input)).toBe(waiting);
        }),
      ),
    );
  });
}
