import { describe, expect, it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  EventId,
  MessageId,
  type OrchestrationV2ThreadProjection,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  type RouterSessionCache,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../serverSettings.ts";
import { decodeSessionCache } from "../usage/cliproxyApi.ts";
import { idleCompactionWindow, type IdleCompactionRecords } from "./IdleCompaction.ts";
import {
  RouterSessionCacheReader,
  routerCacheOverride,
  stoppedTurnRouterOverride,
  warmOnlyCompactionExpiry,
} from "./IdleCompactionRouterCache.fork.ts";
import * as IdleCompactionService from "./IdleCompactionService.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const NOW_MS = Date.parse("2026-12-09T09:00:00.000Z");
const MINUTE_MS = 60_000;
const at = (offset = 0) => DateTime.makeUnsafe(NOW_MS + offset);
const threadId = ThreadId.make("idle-thread");
const runId = RunId.make("run-1");
const instanceId = ProviderInstanceId.make("claudeAgent");
const providerThreadId = ProviderThreadId.make("provider-thread");
const modelSelection = { instanceId, model: "claude-opus-5-5" };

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

const entry = (expiresInMs: number): RouterSessionCache => ({
  kind: "entry",
  expiresAt: DateTime.formatIso(at(expiresInMs)),
  ttlMs: 3_600_000,
});

/**
 * Dec 9, 2026, router session 0525dc01 (T3 delegate 84426b0f): a stopped warm stall kept only its
 * pre-stall usage, so T3 never compacted and the 13:00Z resume rewrote 356k tokens. Stall at T0,
 * stopped at T0+90 min, usage expiring at T0+60 min, router entry running to T0+118 min.
 */
const stoppedAfterLongStall = (): IdleCompactionRecords => {
  const base = records({ cacheExpiresInMs: -30 * MINUTE_MS, usedTokens: 250_000 });
  return {
    ...base,
    runs: base.runs.map((run) => ({ ...run, status: "interrupted" as const })),
    providerThreads: base.providerThreads.map((thread) => ({
      ...thread,
      nativeThreadRef: { driver: thread.driver, nativeId: "native-session", strength: "strong" },
    })),
  };
};

describe("router session cache", () => {
  it("decodes the router's answer: an entry, cold, or no usable lookup", () => {
    expect(decodeSessionCache(null)).toEqual({ kind: "cold" });
    expect(decodeSessionCache({})).toEqual({ kind: "cold" });
    expect(
      decodeSessionCache({ expires_at: "2026-12-09T10:47:56.123456789Z", ttl_ms: 3_600_000 }),
    ).toEqual({ kind: "entry", expiresAt: "2026-12-09T10:47:56.123Z", ttlMs: 3_600_000 });
    expect(decodeSessionCache({ expires_at: "soon" })).toEqual({ kind: "unsupported" });
    expect(decodeSessionCache("ok")).toEqual({ kind: "unsupported" });
  });

  it("arms from the router's entry after a stopped stall, and only then", () => {
    const stopped = stoppedAfterLongStall();
    const nowMs = NOW_MS + MINUTE_MS;
    // Old behaviour: the stale usage reading says the cache already expired.
    expect(idleCompactionWindow(stopped, nowMs)).toBeNull();
    expect(
      idleCompactionWindow(stopped, nowMs, {
        compactSnoozed: false,
        scheduledWakesMs: [],
        cacheExpiresAt: routerCacheOverride(entry(28 * MINUTE_MS)),
      }),
    ).toMatchObject({ endMs: NOW_MS + 28 * MINUTE_MS, startMs: NOW_MS + 26 * MINUTE_MS });
    // The router's entry wins even when the usage reading is later.
    const warm = records({ cacheExpiresInMs: 50 * MINUTE_MS });
    expect(
      idleCompactionWindow(warm, NOW_MS, {
        compactSnoozed: false,
        scheduledWakesMs: [],
        cacheExpiresAt: routerCacheOverride(entry(10 * MINUTE_MS)),
      })?.endMs,
    ).toBe(NOW_MS + 10 * MINUTE_MS);
    // An authoritative cold answer never arms; an unsupported router keeps the usage reading.
    expect(
      idleCompactionWindow(warm, NOW_MS, {
        compactSnoozed: false,
        scheduledWakesMs: [],
        cacheExpiresAt: routerCacheOverride({ kind: "cold" }),
      }),
    ).toBeNull();
    expect(
      idleCompactionWindow(warm, NOW_MS, {
        compactSnoozed: false,
        scheduledWakesMs: [],
        cacheExpiresAt: routerCacheOverride({ kind: "unsupported" }),
      })?.endMs,
    ).toBe(NOW_MS + 50 * MINUTE_MS);
  });

  it.effect.each([
    { name: "a stopped turn reads the router", status: "interrupted", reads: 1, expected: "entry" },
    { name: "a finished turn keeps its usage", status: "completed", reads: 0, expected: undefined },
  ] as const)("dispatch recheck: $name", ({ status, reads, expected }) =>
    Effect.gen(function* () {
      const base = stoppedAfterLongStall();
      let calls = 0;
      const override = yield* stoppedTurnRouterOverride(
        { ...base, runs: base.runs.map((run) => ({ ...run, status })) },
        {
          readRouterSessionCache: ({ session }) =>
            Effect.sync(() => {
              calls++;
              expect(session).toBe("native-session");
              return entry(28 * MINUTE_MS);
            }),
        },
        null,
      );
      expect(calls).toBe(reads);
      expect(override).toBe(
        expected === undefined ? undefined : DateTime.formatIso(at(28 * MINUTE_MS)),
      );
    }),
  );

  // The compaction turn's own deadline: with the stale usage the adapter refused it as expired.
  it.effect.each([
    {
      name: "after a stopped turn",
      status: "interrupted",
      accountMove: false,
      router: entry(28 * MINUTE_MS),
      expected: 28 * MINUTE_MS,
    },
    {
      name: "after a finished turn",
      status: "completed",
      accountMove: false,
      router: entry(28 * MINUTE_MS),
      expected: -30 * MINUTE_MS,
    },
    {
      name: "for an account move",
      status: "completed",
      accountMove: true,
      router: entry(28 * MINUTE_MS),
      expected: 28 * MINUTE_MS,
    },
    {
      name: "when the router says cold",
      status: "interrupted",
      accountMove: false,
      router: { kind: "cold" },
      expected: 0,
    },
    {
      name: "on a router without the lookup",
      status: "interrupted",
      accountMove: false,
      router: { kind: "unsupported" },
      expected: -30 * MINUTE_MS,
    },
  ] as const)("compaction turn deadline $name", ({ status, accountMove, router, expected }) =>
    Effect.gen(function* () {
      const base = stoppedAfterLongStall();
      const expiry = yield* warmOnlyCompactionExpiry(
        { read: () => Effect.succeed(router) },
        {
          usageExpiresAt: DateTime.formatIso(at(-30 * MINUTE_MS)),
          accountMove,
          previousRunStatus: status,
          thread: base.thread,
          providerThread: base.providerThreads[0],
          now: at(),
        },
      );
      expect(expiry === undefined ? undefined : DateTime.toEpochMillis(expiry)).toBe(
        NOW_MS + expected,
      );
    }),
  );

  // The scheduler half of the Dec 9 incident: old code skipped this thread outright.
  it.effect.each([
    { name: "compacts before the router's entry expires", router: entry(28 * MINUTE_MS) },
    { name: "skips when the router says the cache is cold", router: { kind: "cold" } },
    {
      name: "keeps the stale usage on a router without the lookup",
      router: { kind: "unsupported" },
    },
  ] as const)("stopped stall: $name", ({ router }) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS + MINUTE_MS);
      const base = stoppedAfterLongStall();
      const data = {
        ...base,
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
      } as OrchestrationV2ThreadProjection;
      const dispatched: Array<string> = [];
      const reads: Array<string> = [];
      const dependencies = Layer.mergeAll(
        Layer.mock(ScheduledTaskService)({
          list: () => Effect.succeed({ tasks: [] }),
          subscribeList: () => Stream.empty,
        }),
        Layer.mock(Orchestrator.OrchestratorV2)({
          streamDomainEvents: Stream.make({
            id: EventId.make("stopped"),
            type: "run.updated",
            threadId,
            runId,
            occurredAt: at(),
            payload: data.runs[0]!,
          }),
          dispatch: (command) =>
            Effect.sync(() => {
              dispatched.push(command.commandId);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRecoveryThreadIds: () => Effect.succeed([]),
          getThread: () => Effect.succeed(data.thread),
          hasIdleCompactionWait: () => Effect.succeed(false),
          getThreadRecords: () => Effect.succeed(data),
        }),
        Layer.mock(ServerSettings.ServerSettingsService)({
          streamChanges: Stream.never,
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            idleCompaction: "beforeCacheExpires",
          }),
        }),
        Layer.succeed(RouterSessionCacheReader, {
          read: ({ providerThread }) =>
            Effect.sync(() => {
              reads.push(providerThread.nativeThreadRef?.nativeId ?? "");
              return router;
            }),
        }),
      );
      yield* Effect.gen(function* () {
        const service = yield* IdleCompactionService.make;
        yield* service.start();
        yield* TestClock.adjust(24 * MINUTE_MS);
        expect(dispatched).toEqual([]);
        yield* TestClock.adjust(2 * MINUTE_MS);
      }).pipe(Effect.provide(dependencies));
      expect(reads[0]).toBe("native-session");
      expect(dispatched).toEqual(
        router.kind === "entry" ? ["server:idle-compact:idle-thread:run-1"] : [],
      );
    }).pipe(Effect.scoped),
  );
});
