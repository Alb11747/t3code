import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ClaudeKeepWarmActionError,
  type ClaudeKeepWarmHold,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import { MessageId, ProviderTurnId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { SecretProviderId } from "@t3tools/contracts/secretReference";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import type { SettingsSecretValue } from "@t3tools/contracts/settingsSecretValue";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as TestClock from "effect/testing/TestClock";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import * as ClaudeKeepWarmActions from "../orchestration-v2/ClaudeKeepWarmActions.fork.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import { limitRecoveryCommand } from "../orchestration-v2/usageLimitRecovery.ts";
import * as ServerSettings from "../serverSettings.ts";
import { routerHolds } from "../usage/cliproxyApi.ts";
import * as ThreadAccountService from "../usage/ThreadAccountService.fork.ts";
import * as ClaudeKeepWarm from "./ClaudeKeepWarm.fork.ts";

const threadId = ThreadId.make("thread-keep-warm");
const hold = { resetAt: "2026-11-03T15:00:00.000Z", releaseAt: "2026-11-03T13:59:00.000Z" };
// The fixture hub's account whose router alias is HMAC-SHA256("key", '["claude","7"]').
const WARM = "warm@example.com";

it("allows keep-warm holds without replacing an explicit stream idle timeout", () => {
  const environment = { ANTHROPIC_CUSTOM_HEADERS: "X-Existing: 1" };
  const defaults = ClaudeKeepWarm.keepWarmClaudeEnvironment(environment);
  assert.equal(defaults.CLAUDE_STREAM_IDLE_TIMEOUT_MS, "3600000");
  assert.equal(defaults.ANTHROPIC_CUSTOM_HEADERS, "X-Existing: 1\nX-T3-Keep-Warm: 1");
  assert.deepEqual(environment, { ANTHROPIC_CUSTOM_HEADERS: "X-Existing: 1" });
  assert.equal(
    ClaudeKeepWarm.keepWarmClaudeEnvironment({ CLAUDE_STREAM_IDLE_TIMEOUT_MS: "1200000" })
      .CLAUDE_STREAM_IDLE_TIMEOUT_MS,
    "1200000",
  );
});

function fixture(
  control: {
    status: number;
    body: unknown;
    conflict?: boolean;
    delaySecondRead?: boolean;
    failDelete?: boolean;
    usageOverride?: boolean;
    unconfirmed?: boolean;
  },
  managementKey: SettingsSecretValue = "key",
  otherHubBody?: unknown,
) {
  const requests: Array<{ method: string; path: string; body: unknown }> = [];
  const mutations: Array<string> = [];
  const http = HttpClient.make((request) =>
    Effect.gen(function* () {
      if (control.delaySecondRead && requests.length === 1) {
        control.delaySecondRead = false;
        yield* Effect.sleep("1 second");
      }
      const url = new URL(request.url);
      const body =
        request.body._tag === "Uint8Array"
          ? JSON.parse(new TextDecoder().decode(request.body.body))
          : undefined;
      const path = url.pathname;
      requests.push({ method: request.method, path, body });
      if (request.method !== "GET") mutations.push(url.origin);
      assert.equal(request.headers.authorization, "Bearer key");
      const accounts = { files: [{ id: "a", auth_index: "7", provider: "claude", email: WARM }] };
      const overrideResponse = {
        usage_override: control.usageOverride === true,
        reset_release: true,
        keep_warm_releases:
          request.method === "POST" && body?.sessions && !control.unconfirmed
            ? [
                {
                  session: `claude:${body.sessions[0]}`,
                  override: body.override,
                  tier: body.tier,
                  max_used_percent: body.max_used_percent,
                  scope: body.scope,
                  ...(body.permanent
                    ? { permanent: true }
                    : body.expires_at
                      ? { expires_at: body.expires_at }
                      : { current_reset: true, expires_at: hold.resetAt }),
                },
              ]
            : [],
      };
      return HttpClientResponse.fromWeb(
        request,
        request.method === "DELETE" && control.failDelete
          ? Response.json({}, { status: 500 })
          : request.method !== "GET"
            ? Response.json(overrideResponse, { status: control.conflict ? 409 : 200 })
            : path.endsWith("/auth-files")
              ? Response.json(accounts)
              : url.hostname === "other.test"
                ? Response.json(otherHubBody)
                : Response.json(
                    typeof control.body === "object" && control.body !== null
                      ? { reset_release: true, ...control.body }
                      : control.body,
                    { status: control.status },
                  ),
      );
    }),
  );
  const layer = Layer.effect(ClaudeKeepWarm.ClaudeKeepWarm, ClaudeKeepWarm.make).pipe(
    Layer.provide([
      ServerSettings.layerTest({
        usageLimitSources: {
          [UsageLimitSourceId.make("hub")]: {
            kind: "cliproxy",
            url: "https://hub.test",
            managementKey,
            enabled: true,
          },
          ...(otherHubBody === undefined
            ? {}
            : {
                [UsageLimitSourceId.make("other")]: {
                  kind: "cliproxy" as const,
                  url: "https://other.test",
                  managementKey,
                  enabled: true,
                },
              }),
          [UsageLimitSourceId.make("http-quota")]: {
            kind: "http",
            url: "https://quota.test/v1",
            managementKey: "quota-token",
            enabled: true,
          },
        },
      }),
      Layer.succeed(HttpClient.HttpClient, http),
      Layer.succeed(SecretResolver.SecretResolver, {
        read: (references) => Effect.succeed(references.map(() => "key")),
        invalidate: () => Effect.void,
        label: (provider) => Effect.succeed(provider),
      }),
      NodeCrypto.layer,
    ]),
  );
  return { requests, mutations, layer };
}

/** The orchestrator as a restore reads it: the native sessions the thread has used. */
const threadSessions = (...sessions: ReadonlyArray<string>) =>
  Layer.mock(Orchestrator.OrchestratorV2)({
    getThreadRecords: () =>
      Effect.succeed({
        attempts: sessions.map((nativeThreadId) => ({ nativeThreadId })),
        runs: [],
        turnItems: [],
      } as never),
  });

function fakeSession(session: string, index: number, startedAt?: number) {
  const shown: Array<ClaudeKeepWarmHold | null> = [];
  const paused: Array<ClaudeKeepWarmHold> = [];
  let hold: ClaudeKeepWarmHold | null = null;
  const turn = () => ({
    threadId: ThreadId.make(`${threadId}-${index}`),
    runId: RunId.make(`run-${index}`),
    providerTurnId: ProviderTurnId.make(`turn-${index}`),
    session,
    hold,
    ...(startedAt === undefined ? {} : { startedAt }),
  });
  return {
    shown,
    paused,
    session: {
      turn: Effect.sync(turn),
      show: (_turn, next) =>
        Effect.sync(() => {
          hold = next;
          shown.push(next);
        }),
      restore: (turn, rollback) =>
        Effect.sync(() => {
          hold = rollback ? turn.hold : null;
          if (rollback) shown.push(hold);
        }),
      pause: (_turn, next) => Effect.sync(() => void paused.push(next)),
    } satisfies ClaudeKeepWarm.ClaudeKeepWarmSession,
  };
}

it.effect.each([
  { name: "clears an earlier request beyond the skew allowance", skewSeconds: 11, held: false },
  {
    name: "preserves the adapter deadline for a router clock two seconds behind",
    skewSeconds: 2,
    held: true,
  },
])("$name when polling a reused session", ({ skewSeconds, held }) => {
  const { layer } = fixture({
    status: 200,
    body: {
      pins: [],
      held: [
        {
          session: "reused",
          kind: "keep_warm",
          since: "2026-11-03T13:00:00Z",
          release_at: "2026-11-03T14:00:00Z",
          reset_at: "2026-11-03T15:00:00Z",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const startedAt = Date.parse("2026-11-03T13:00:00Z") + skewSeconds * 1_000;
    const reused = fakeSession("reused", 1, startedAt);
    yield* keepWarm.register(reused.session);
    const turn = (yield* reused.session.turn)!;
    assert.isTrue(yield* keepWarm.checkStartupHold!(turn.threadId, turn.runId));
    assert.deepEqual(reused.shown, []);
    yield* TestClock.adjust("30 seconds");
    const live = yield* keepWarm.find(turn.threadId);
    if (held) {
      assert.isNotNull(live);
      assert.equal(
        ClaudeKeepWarm.routerHoldDeadline(live?.turn.hold, startedAt),
        Date.parse("2026-11-03T14:00:00Z"),
      );
    } else {
      assert.deepEqual(reused.shown, [null]);
      assert.isNull(live);
    }
  }).pipe(Effect.scoped, Effect.provide(layer));
});

it.effect("shows the session's newest hold, with one control read per interval", () => {
  const { requests, layer } = fixture(
    {
      status: 200,
      body: {
        pins: [],
        held: [
          {
            session: "root",
            kind: "keep_warm",
            since: "2026-11-03T13:00:00Z",
            release_at: "2026-11-03T14:30:00.123456789Z",
            reset_at: "2026-11-03T15:00:00Z",
          },
          {
            session: "root",
            account: "account-d35f1b129b54c235",
            kind: "keep_warm",
            since: "2026-11-03T13:30:00Z",
            release_at: "2026-11-03T13:59:00+00:00",
            reset_at: "2026-11-03T15:00:00Z",
          },
          {
            session: "other",
            kind: "keep_warm",
            release_at: "2026-11-03T13:10:00Z",
            reset_at: "2026-11-03T15:00:00Z",
          },
        ],
      },
    },
    { provider: SecretProviderId.make("vault"), reference: "cliproxy#key" },
  );
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const first = fakeSession("root", 1);
    const second = fakeSession("quiet", 2);
    yield* keepWarm.register(first.session);
    yield* keepWarm.register(second.session);
    yield* TestClock.adjust("30 seconds");
    // The hold names its account by email, read once from the hub's account list.
    const newest = { ...hold, account: WARM, quotaWaitSince: "2026-11-03T13:30:00.000Z" };
    assert.deepEqual(first.shown, [newest]);
    assert.deepEqual(second.shown, [null]);
    assert.deepEqual(
      requests.map((request) => request.path),
      ["/v0/management/control", "/v0/management/auth-files"],
    );
    const found = yield* keepWarm.find(ThreadId.make(`${threadId}-1`));
    assert.deepEqual(found?.turn.hold, newest);
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect("keeps the weekly window of a keep-warm hold", () => {
  const { layer } = fixture({
    status: 200,
    body: {
      held: [
        {
          session: "root",
          kind: "keep_warm",
          release_at: "2026-11-03T13:59:00Z",
          reset_at: "2026-11-03T15:00:00Z",
          window: "7d",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const weekly = fakeSession("root", 1);
    yield* keepWarm.register(weekly.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(weekly.shown, [{ ...hold, window: "7d" }]);
    assert.include(ClaudeKeepWarm.describeKeepWarmHold({ ...hold, window: "7d" }), "weekly");
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect("shows the router's root row for a session, never preferring a kind", () => {
  const { layer } = fixture({
    status: 200,
    body: {
      held: [
        {
          session: "root",
          kind: "keep_warm",
          reason: "protected_reserve",
          since: "2026-11-03T13:00:00Z",
          release_at: "2026-11-03T13:30:00Z",
          reset_at: "2026-11-03T15:00:00Z",
          root_request: true,
        },
        // A native subagent's newer request reports the parent's session; its fresh prefix is
        // cold, so the router lists it as a pin. It must not relabel the stalled turn as held.
        {
          session: "root",
          account: "account-d35f1b129b54c235",
          kind: "pin",
          since: "2026-11-03T13:10:00Z",
          release_at: "2026-11-03T13:59:00Z",
          reset_at: "2026-11-03T15:00:20Z",
          window: "7d",
        },
        // A stall the router reports without a reset still shows, as reset unknown.
        {
          session: "noreset",
          kind: "keep_warm",
          release_at: "2026-11-03T13:45:00Z",
        },
        // An excluded account has no reset.
        {
          session: "excluded",
          account: "account-d35f1b129b54c235",
          kind: "pin",
          release_at: "2026-11-03T13:40:00Z",
          window: "unknown",
          reason: "excluded",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const root = fakeSession("root", 1);
    const excluded = fakeSession("excluded", 2);
    const noReset = fakeSession("noreset", 3);
    yield* keepWarm.register(root.session);
    yield* keepWarm.register(excluded.session);
    yield* keepWarm.register(noReset.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(root.shown, [
      {
        routerReason: "protected_reserve",
        protectedReserve: true,
        releaseAt: "2026-11-03T13:30:00.000Z",
        resetAt: "2026-11-03T15:00:00.000Z",
        quotaWaitSince: "2026-11-03T13:00:00.000Z",
      },
    ]);
    assert.deepEqual(noReset.shown, [
      {
        releaseAt: "2026-11-03T13:45:00.000Z",
        resetAt: "2026-11-03T13:45:00.000Z",
        resetUnknown: true,
      },
    ]);
    assert.deepEqual(excluded.shown, [
      {
        kind: "pin",
        routerReason: "excluded",
        account: WARM,
        releaseAt: "2026-11-03T13:40:00.000Z",
        resetAt: "2026-11-03T13:40:00.000Z",
        resetUnknown: true,
      },
    ]);
  }).pipe(Effect.provide(layer), Effect.scoped);
});

// Review of the hold-stall rework: a root pin row with an "unknown" window lost to a subagent's
// newer stall row that started in the same turn, so the held turn showed as stalled.
it.effect("keeps a root pin row of this turn ahead of a subagent's newer stall row", () => {
  const { layer } = fixture({
    status: 200,
    body: {
      held: [
        {
          session: "root",
          kind: "pin",
          reason: "no_room",
          since: "2026-11-03T13:00:00Z",
          release_at: "2026-11-03T13:30:00Z",
          reset_at: "2026-11-03T15:00:00Z",
          window: "unknown",
          root_request: true,
        },
        {
          session: "root",
          kind: "keep_warm",
          since: "2026-11-03T13:10:00Z",
          release_at: "2026-11-03T13:40:00Z",
          reset_at: "2026-11-03T15:00:00Z",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const root = fakeSession("root", 1, Date.parse("2026-11-03T12:55:00Z"));
    yield* keepWarm.register(root.session);
    yield* TestClock.adjust("30 seconds");
    assert.equal(root.shown[0]?.kind, "pin");
    assert.equal(root.shown[0]?.routerReason, "no_room");
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect.each([
  { reason: "short_cap", explanation: "short-session cap" },
  { reason: "protected_reserve", explanation: "usage reserve" },
] as const)("shows the router policy for a $reason hold", ({ reason, explanation }) => {
  const { layer } = fixture({
    status: 200,
    body: {
      plugin: { version: "0.43.1" },
      pins: [],
      held: [
        {
          session: "root",
          account: "account-d35f1b129b54c235",
          since: "2026-11-03T13:00:00Z",
          release_at: "2026-11-03T13:05:00Z",
          window: "5h",
          reset_at: "2026-11-03T15:00:00Z",
          kind: "pin",
          reason,
          root_request: true,
          cache: "warm",
          cache_expires_at: "2026-11-03T14:00:00.5-00:00",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const capped = fakeSession("root", 1);
    yield* keepWarm.register(capped.session);
    yield* TestClock.adjust("30 seconds");
    const shown = {
      kind: "pin",
      routerReason: reason,
      ...(reason === "short_cap" ? { reason } : { protectedReserve: true as const }),
      account: WARM,
      cache: "warm",
      cacheExpiresAt: "2026-11-03T14:00:00.500Z",
      releaseAt: "2026-11-03T13:05:00.000Z",
      resetAt: "2026-11-03T15:00:00.000Z",
      quotaWaitSince: "2026-11-03T13:00:00.000Z",
    } as const;
    assert.deepEqual(capped.shown, [shown]);
    // A pin keeps its cache until it expires, so nothing may call it cold or advise a move.
    const outcome = ClaudeKeepWarm.routerHoldOutcome(threadId, shown);
    const { reason: told, next } = outcome;
    assert.equal(outcome.hold?.action, "pause");
    assert.include(told, "still warm until 2026-11-03T14:00:00.500Z");
    assert.notInclude(told + next, "cold");
    assert.include(next, "do not move it");
    assert.notInclude(next, "t3_thread_stall_action");
    const notice = ClaudeKeepWarm.describeKeepWarmHold(shown);
    assert.include(notice, explanation);
    assert.include(notice, shown.resetAt);
    assert.notInclude(notice, "set to wait");
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect("drops held rows without a known kind instead of guessing one", () => {
  const { layer } = fixture({
    status: 200,
    body: {
      held: [
        {
          session: "unmarked",
          release_at: "2026-11-03T13:40:00Z",
          reset_at: "2026-11-03T15:00:00Z",
        },
        {
          session: "other",
          kind: "steer",
          release_at: "2026-11-03T13:40:00Z",
          reset_at: "2026-11-03T15:00:00Z",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const unmarked = fakeSession("unmarked", 1);
    const other = fakeSession("other", 2);
    yield* keepWarm.register(unmarked.session);
    yield* keepWarm.register(other.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(unmarked.shown, [null]);
    assert.deepEqual(other.shown, [null]);
  }).pipe(Effect.provide(layer), Effect.scoped);
});

// Dec 22, 2026: a background subagent waited at the router for 4.75 hours, 2.6 of them after its
// parent's turn had ended, when nothing showed the wait.
it.effect("shows a subagent's wait after its parent's turn, until the row ends", () => {
  const row = {
    session: "parent",
    kind: "pin",
    reason: "short_cap",
    since: "2026-11-03T13:00:00Z",
    release_at: hold.releaseAt,
    reset_at: hold.resetAt,
  };
  const subagentRow = (agent: string, minute: number) => ({
    ...row,
    agent_id: agent,
    since: `2026-11-03T13:0${minute}:00Z`,
  });
  const control: { status: number; body: unknown } = {
    status: 200,
    body: {
      held: [subagentRow("b", 5), subagentRow("a", 0), { ...row, root_request: true }],
    },
  };
  // The second router never answers with a control view, as when it is offline.
  const { layer, requests } = fixture(control, "key", "offline");
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const shown: Array<ClaudeKeepWarm.ClaudeSubagentWait | null> = [];
    let requesters: ReadonlyArray<ClaudeKeepWarm.ClaudeSubagentRequester> = [];
    const agent = (
      agentId: string,
      options?: { taskId?: string; minute?: number; ended?: true },
    ) => ({
      agentId,
      taskId: options?.taskId ?? agentId,
      running: options?.ended !== true,
      startedAt: DateTime.makeUnsafe(`2026-11-03T13:0${options?.minute ?? 0}:00Z`),
    });
    yield* keepWarm.register({
      ...fakeSession("parent", 1).session,
      turn: Effect.succeed(null),
      subagents: Effect.sync(() =>
        requesters.length === 0 ? null : { session: "parent", requesters },
      ),
      showSubagentHold: (wait) => Effect.sync(() => void shown.push(wait)),
    });
    yield* TestClock.adjust("30 seconds");
    assert.lengthOf(requests, 0, "an idle session with no subagent needs no router read");

    requesters = [agent("a"), agent("b")];
    const wait = { ...hold, kind: "pin", routerReason: "short_cap", reason: "short_cap" } as const;
    const waits = (named: boolean, ...taskIds: string[]) => ({ hold: wait, taskIds, named });
    const next = TestClock.adjust("30 seconds").pipe(Effect.map(() => shown.splice(0)));
    assert.deepEqual(yield* next, [waits(true, "a")]);
    // A renewed `since` does not move the wait to the other subagent.
    control.body = { held: [subagentRow("b", 6), subagentRow("a", 1)] };
    assert.deepEqual(yield* next, [waits(true, "a")]);
    // The router keeps a stopped subagent's row until that hold's own limit.
    requesters = [agent("a", { ended: true }), agent("b", { minute: 5 })];
    assert.deepEqual(yield* next, [waits(true, "b")]);
    control.body = { held: [subagentRow("a", 1)] };
    assert.deepEqual(yield* next, [null]);
    // A router before 0.75 names no agent: only those that had started by then can wait.
    control.body = { held: [row] };
    requesters = [agent("a"), agent("b", { minute: 5 })];
    assert.deepEqual(yield* next, [waits(true, "a")]);
    requesters = [agent("a"), agent("b")];
    assert.deepEqual(yield* next, [waits(false, "a", "b")]);
    requesters = [agent("b", { minute: 5 })];
    assert.deepEqual(yield* next, [null]);
    // A workflow's member waits on the workflow's row; an unknown agent's wait has no name.
    control.body = { held: [subagentRow("member", 1), subagentRow("a-nested", 1)] };
    requesters = [agent("flow"), agent("member", { taskId: "flow" })];
    assert.deepEqual(yield* next, [waits(true, "flow")]);
    control.body = { held: [subagentRow("a-nested", 1)] };
    assert.deepEqual(yield* next, [waits(false, "flow")]);
    // A failed read of the router that holds it is no evidence that the wait ended.
    control.status = 500;
    assert.deepEqual(yield* next, []);
    // The root's own request is not a subagent's.
    control.status = 200;
    control.body = { held: [{ ...row, root_request: true }] };
    assert.deepEqual(yield* next, [null]);
  }).pipe(Effect.provide(layer), Effect.scoped);
});

// Fork audit, Dec 22, 2026: one failed read closed the hold on every waiting turn.
it.effect("keeps a shown hold through failed reads and drops it once the router says so", () => {
  const control: { status: number; body: unknown } = {
    status: 200,
    body: {
      held: [
        {
          session: "root",
          kind: "keep_warm",
          release_at: hold.releaseAt,
          reset_at: hold.resetAt,
        },
      ],
    },
  };
  const { layer } = fixture(control);
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const live = fakeSession("root", 1);
    yield* keepWarm.register(live.session);
    yield* TestClock.adjust("30 seconds");
    assert.isNotNull(live.shown.at(-1));
    control.status = 500;
    yield* TestClock.adjust("1 minute");
    assert.notInclude(live.shown, null);
    control.status = 200;
    control.body = { held: [] };
    yield* TestClock.adjust("30 seconds");
    assert.isNull(live.shown.at(-1));
  }).pipe(Effect.scoped, Effect.provide(layer));
});

it.effect("treats a router without the control endpoint as holding nothing", () => {
  const { layer } = fixture({ status: 404, body: { error: "not found" } });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const stalled = fakeSession("root", 1);
    yield* keepWarm.register(stalled.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(stalled.shown, [null]);
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect.each([
  { name: "the alias a 0.28.0 router publishes", held: "account-aaaaaaaaaaaaaaaa" },
  { name: "the legacy alias it has not renamed yet", held: "account-d35f1b129b54c235" },
])("names a hold's account by $name", ({ held }) => {
  const { layer } = fixture({
    status: 200,
    body: {
      accounts: [
        {
          account: "account-aaaaaaaaaaaaaaaa",
          provider: "claude",
          auth_index: "7",
          legacy_account: "account-d35f1b129b54c235",
        },
      ],
      held: [
        {
          session: "root",
          account: held,
          kind: "keep_warm",
          release_at: "2026-11-03T13:59:00Z",
          reset_at: "2026-11-03T15:00:00Z",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const stalled = fakeSession("root", 1);
    yield* keepWarm.register(stalled.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(stalled.shown, [{ ...hold, account: WARM }]);
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect("runs keep-warm actions against the stalled turn", () => {
  const control: Parameters<typeof fixture>[0] = {
    status: 200,
    body: {
      held: [
        {
          session: "root",
          kind: "keep_warm",
          release_at: hold.releaseAt,
          reset_at: hold.resetAt,
        },
      ],
    },
  };
  const { requests, layer } = fixture(control);
  const dispatched: Array<OrchestrationV2ServerCommand> = [];
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const stalled = fakeSession("root", 1);
    yield* keepWarm.register(stalled.session);
    const actions = yield* ClaudeKeepWarmActions.make;
    const stalledThread = ThreadId.make(`${threadId}-1`);

    const idle = yield* Effect.flip(actions.run({ threadId: stalledThread, action: "release" }));
    assert.instanceOf(idle, ClaudeKeepWarmActionError);

    yield* TestClock.adjust("30 seconds");
    const notWaiting = yield* Effect.flip(
      actions.run({ threadId: stalledThread, action: "stop_waiting" }),
    );
    assert.equal(notWaiting.detail, "This thread is not waiting for its chosen account.");
    yield* actions.run({ threadId: stalledThread, action: "pause" });
    assert.deepEqual(stalled.paused, [hold]);

    yield* actions.run({ threadId: stalledThread, action: "compact" });
    assert.deepEqual(
      dispatched.map((command) => command.type),
      ["message.dispatch", "message.dispatch", "run.interrupt"],
    );
    const [compact, resume] = dispatched;
    assert.deepInclude(compact, { text: "/compact" });
    assert.deepInclude(resume, {
      afterCompactionMessageId: MessageId.make("keep-warm-compact:run-1"),
    });
    // Compaction runs on the still-warm account, so it never releases the conversation.
    assert.isFalse(requests.some((request) => request.method === "POST"));

    yield* actions.run({
      threadId: stalledThread,
      action: "release",
      requestId: "00000000-0000-4000-8000-000000000001",
    });
    assert.deepInclude(requests.at(-1), {
      method: "POST",
      path: "/v0/management/control/keep-warm",
      body: { sessions: ["root"], request_id: "00000000-0000-4000-8000-000000000001" },
    });
    assert.deepEqual(stalled.shown.at(-1), {
      ...hold,
      released: true,
      overrideUntil: hold.resetAt,
    });

    // A released turn takes only `restore`, which lets the proxy hold it again.
    const moved = yield* Effect.flip(actions.run({ threadId: stalledThread, action: "switch" }));
    assert.instanceOf(moved, ClaudeKeepWarmActionError);
    const released = yield* Effect.flip(actions.run({ threadId: stalledThread, action: "pause" }));
    assert.instanceOf(released, ClaudeKeepWarmActionError);
    yield* actions.run({ threadId: stalledThread, action: "restore" });
    assert.deepInclude(requests.at(-1), {
      method: "DELETE",
      path: "/v0/management/control/keep-warm",
      body: { sessions: ["root"] },
    });
    assert.isNull(yield* keepWarm.find(stalledThread));
    yield* TestClock.adjust("30 seconds");
    const restored = yield* Effect.flip(
      actions.run({ threadId: stalledThread, action: "restore" }),
    );
    assert.instanceOf(restored, ClaudeKeepWarmActionError);

    // The router's own switch waits for a new prompt, so a turn waiting between tool calls would
    // never move. Only a named account moves it (2026-12-18).
    const posts = requests.length;
    const refused = yield* Effect.flip(actions.run({ threadId: stalledThread, action: "switch" }));
    assert.include(refused.detail, "Choose the account to switch to");
    assert.lengthOf(requests, posts);
    control.conflict = true;
    // A release the router refuses reopens the stall instead of leaving it marked released.
    yield* Effect.flip(actions.run({ threadId: stalledThread, action: "release" }));
    assert.deepEqual(stalled.shown.slice(-2), [
      { ...hold, released: true, overrideUntil: hold.resetAt },
      hold,
    ]);
  }).pipe(
    Effect.provide(
      Layer.merge(
        layer,
        Layer.mock(Orchestrator.OrchestratorV2)({
          getThreadRecords: () =>
            Effect.succeed({ attempts: [], runs: [], turnItems: [] } as never),
          dispatch: (command) =>
            Effect.sync(() => {
              dispatched.push(command);
              return {} as never;
            }),
        }),
      ),
    ),
    Effect.scoped,
  );
});

it.effect.each([
  { action: "stop_waiting", set: { account: WARM, stall: false, stallResumesAt: hold.resetAt } },
  { action: "allow_fallback", set: { account: WARM, stall: false, stallResumesAt: hold.resetAt } },
  // An override would send the request to the spent pinned account, so fallback stays available.
  {
    action: "stop_waiting",
    override: true,
    set: { account: WARM, stall: false, stallResumesAt: hold.resetAt },
  },
  // What older clients' Back to normal sends; it means the same for a pin hold.
  { action: "release", error: "cannot override" },
  {
    action: "stop_waiting",
    resetUnknown: true,
    set: { account: WARM, stall: false, stallResumesAt: "1970-01-01T01:00:30.000Z" },
  },
  // At its limit the worker reserve no longer matters, so the pin can fall back.
  {
    action: "allow_fallback",
    workerReserve: true,
    spent: true,
    override: true,
    set: { account: WARM, stall: false, stallResumesAt: hold.resetAt },
  },
  // Stopping keeps the thread's own choice over a router pin it did not set: a choice that never
  // waited does not start waiting, and a stop in force keeps its resume (2026-12-03).
  {
    action: "stop_waiting",
    choice: { sourceId: "hub", account: "account-0000000000000002", stall: false },
    set: { account: "account-0000000000000002", stall: false },
  },
  {
    action: "stop_waiting",
    choice: {
      sourceId: "hub",
      account: "account-0000000000000002",
      stall: false,
      stallResumesAt: "1970-01-02T00:00:00.000Z",
    },
    set: {
      account: "account-0000000000000002",
      stall: false,
      stallResumesAt: "1970-01-02T00:00:00.000Z",
    },
  },
  {
    action: "stop_waiting",
    choice: { sourceId: "hub", account: "account-d35f1b129b54c235", stall: true },
    set: { account: "account-d35f1b129b54c235", stall: false, stallResumesAt: hold.resetAt },
  },
  { action: "stop_waiting", noAlternative: true, error: "No other account is available" },
  { action: "stop_waiting", fallbackPin: true, error: "The pin does not wait" },
  { action: "pause", paused: true },
  { action: "switch", error: "Choose the account to switch to" },
  { action: "compact", error: "a compaction would wait too" },
  { action: "pause", resetUnknown: true, error: "does not know when this account resets" },
  // The cap holds the thread whether or not it waits for the account, so nothing is re-pinned.
  { action: "stop_waiting", shortCap: true, error: "short-session cap" },
  { action: "release", shortCap: true, error: "short-session cap" },
  { action: "stop_waiting", reserve: true, error: "usage reserve" },
  // The worker reserve holds an account with quota, so a pin on it keeps its wait.
  { action: "allow_fallback", workerReserve: true, error: "usage reserve" },
  { action: "allow_fallback", workerReserve: true, override: true, error: "Use release" },
  { action: "release", reserve: true, error: "usage reserve" },
  { action: "compact", shortCap: true, error: "short-session cap" },
  { action: "pause", shortCap: true, paused: true },
  {
    action: "pause",
    shortCap: true,
    resetUnknown: true,
    error: "You can switch accounts.",
  },
] as const)("maps $action on a pin hold (short cap: $shortCap)", (row) => {
  const { requests, layer } = fixture({
    status: 200,
    ...("override" in row ? { usageOverride: true } : {}),
    body: {
      ...("override" in row ? { usage_override: true } : {}),
      plugin: { version: "override" in row ? "0.59.0" : "0.58.0" },
      pins: [
        {
          session: "root",
          account: "account-d35f1b129b54c235",
          stall: !("fallbackPin" in row || "reserve" in row || "shortCap" in row),
        },
      ],
      held: [
        {
          session: "root",
          account: "account-d35f1b129b54c235",
          kind: "pin",
          ...("shortCap" in row ? { reason: "short_cap" } : {}),
          ...("reserve" in row ? { reason: "protected_reserve" } : {}),
          ...("workerReserve" in row ? { reason: "worker_cap" } : {}),
          ...("spent" in row ? { hold: { used: 1 } } : {}),
          release_at: hold.releaseAt,
          ...("resetUnknown" in row ? {} : { reset_at: hold.resetAt }),
        },
      ],
    },
  });
  const sets: Array<unknown> = [];
  const instanceId = ProviderInstanceId.make("claude");
  const model = "claude-sonnet-5-5";
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const stalled = fakeSession("root", 1);
    yield* keepWarm.register(stalled.session);
    yield* TestClock.adjust("30 seconds");
    const actions = yield* ClaudeKeepWarmActions.make;
    const result = yield* Effect.result(
      actions.run({ threadId: ThreadId.make(`${threadId}-1`), action: row.action }),
    );
    if ("error" in row) {
      assert.include(Result.isFailure(result) ? result.failure.detail : "", row.error);
    } else {
      assert.isTrue(Result.isSuccess(result));
    }
    assert.deepEqual(sets, "set" in row ? [{ threadId: `${threadId}-1`, ...row.set }] : []);
    assert.equal(stalled.paused.length, "paused" in row ? 1 : 0);
    // A pin hold is never released or switched through the keep-warm control.
    assert.isFalse(requests.some((request) => request.method !== "GET"));
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        layer,
        Layer.mock(Orchestrator.OrchestratorV2)({
          getThreadRecords: () =>
            Effect.succeed({
              thread: {
                modelSelection: { instanceId, model },
                ...("choice" in row ? { accountChoice: row.choice } : {}),
              },
            } as never),
        }),
        Layer.succeed(ThreadAccountService.ThreadAccounts, {
          ...ThreadAccountService.ThreadAccounts.defaultValue(),
          set: (input) => Effect.sync(() => void sets.push(input)),
          state: () =>
            Effect.succeed({
              instanceId,
              sourceId: UsageLimitSourceId.make("hub"),
              owner: null,
              next: null,
              accounts: [
                {
                  id: "spare",
                  driver: ProviderDriverKind.make("claudeAgent"),
                  routerAlias: RouterAccountAlias.make("account-0000000000000001"),
                  email: "spare@example.com",
                  usageLimits: {
                    checkedAt: hold.releaseAt,
                    windows: [
                      {
                        id: "five_hour",
                        kind: "session",
                        label: "5h",
                        usedPercent: "noAlternative" in row ? 100 : 25,
                      },
                      { id: "monthly_spend", kind: "monthly", label: "Spend", usedPercent: 100 },
                      { id: "seven_day_opus", kind: "weekly", label: "Opus", usedPercent: 100 },
                    ],
                  },
                },
              ],
            }),
        }),
      ),
    ),
    Effect.scoped,
  );
});

it.effect.each([
  { reason: "protected_reserve", kind: "pin" },
  { reason: "short_cap", kind: "pin" },
  { reason: undefined, kind: "pin" },
  { reason: undefined, kind: "keep_warm" },
  {
    reason: "protected_reserve",
    kind: "pin",
    timing: { forMinutes: 7 },
    expiry: "1970-01-01T00:07:30.000Z",
  },
  { reason: "short_cap", kind: "pin", timing: { untilReset: true }, expiry: hold.resetAt },
] as const)("overrides and restores a $kind hold ($reason) without changing its pin", (row) => {
  const control = {
    status: 200,
    usageOverride: true,
    body: {
      usage_override: true,
      plugin: { version: "0.59.0" },
      pins: [{ session: "root", account: "account-d35f1b129b54c235", stall: true }],
      held: [
        {
          session: "root",
          account: "account-d35f1b129b54c235",
          kind: row.kind,
          reason: row.reason,
          release_at: hold.releaseAt,
          reset_at: hold.resetAt,
        },
      ],
    },
  };
  const { requests, layer } = fixture(control);
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const stalled = fakeSession("root", 1);
    const stalledThread = ThreadId.make(`${threadId}-1`);
    yield* keepWarm.register(stalled.session);
    yield* TestClock.adjust("30 seconds");
    const actions = yield* ClaudeKeepWarmActions.make;
    if (row.reason === "protected_reserve") {
      const refused = yield* Effect.flip(
        actions.run({ threadId: stalledThread, action: "stop_waiting" }),
      );
      assert.include(refused.detail, "Use release");
    }
    yield* actions.run({
      threadId: stalledThread,
      action: "release",
      ...("timing" in row && "forMinutes" in row.timing
        ? {}
        : { requestId: "00000000-0000-4000-8000-000000000002" }),
      ...("timing" in row ? row.timing : {}),
    });
    const posted = requests.find((request) => request.method === "POST")?.body as {
      request_id: string;
    };
    assert.match(
      posted.request_id,
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    );
    if (!("timing" in row && "forMinutes" in row.timing))
      assert.equal(posted.request_id, "00000000-0000-4000-8000-000000000002");
    const expiry = "expiry" in row ? row.expiry : hold.resetAt;
    assert.deepInclude(stalled.shown.at(-1), { released: true, overrideUntil: expiry });
    yield* actions.run({ threadId: stalledThread, action: "restore" });
    assert.deepEqual(
      requests.filter((request) => request.method !== "GET"),
      [
        {
          method: "POST",
          path: "/v0/management/control/keep-warm",
          body: {
            sessions: ["root"],
            override: true,
            tier: "full",
            request_id: posted.request_id,
            ...(expiry === hold.resetAt ? {} : { expires_at: expiry }),
          },
        },
        {
          method: "DELETE",
          path: "/v0/management/control/keep-warm",
          body: { sessions: ["root"] },
        },
      ],
    );
    assert.isNull(yield* keepWarm.find(stalledThread));
  }).pipe(Effect.provide(Layer.merge(layer, threadSessions("root"))), Effect.scoped);
});

it.effect(
  "uses the hub that supplied the displayed hold and treats expired restore as a no-op",
  () => {
    const pin = {
      session: "root",
      kind: "pin",
      reason: "protected_reserve",
      release_at: hold.releaseAt,
      reset_at: hold.resetAt,
    };
    const body = { usage_override: true, plugin: { version: "0.59.0" }, held: [pin] };
    const control = { status: 200, usageOverride: true, unconfirmed: true, body };
    const { requests, mutations, layer } = fixture(control, "key", {
      ...body,
      held: [{ ...pin, release_at: hold.resetAt }],
    });
    return Effect.gen(function* () {
      const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const stalled = fakeSession("root", 1);
      const stalledThread = ThreadId.make(`${threadId}-1`);
      yield* keepWarm.register(stalled.session);
      yield* TestClock.adjust("30 seconds");
      yield* TestClock.adjust("11 seconds");
      const shown = stalled.shown.at(-1);
      assert.equal(shown?.releaseAt, hold.releaseAt);
      control.status = 503;
      const actions = yield* ClaudeKeepWarmActions.make;
      const input = { threadId: stalledThread, action: "release", forMinutes: 1 } as const;
      const reads = requests.filter((request) => request.method === "GET").length;
      const unavailable = yield* Effect.flip(actions.run(input));
      assert.include(unavailable.detail, "does not support");
      assert.deepEqual(mutations, []);
      assert.deepEqual(stalled.shown.at(-1), shown);
      control.status = 200;
      const refusal = yield* Effect.flip(actions.run(input));
      assert.include(refusal.detail, "did not confirm");
      assert.deepEqual(stalled.shown.at(-1), shown);
      control.unconfirmed = false;
      yield* actions.run(input);
      assert.deepEqual(mutations, ["https://hub.test", "https://hub.test"]);
      assert.equal(requests.filter((request) => request.method === "GET").length, reads + 3);
      const active = (yield* keepWarm.find(stalledThread))!.turn;
      yield* TestClock.adjust("1 minute");
      yield* keepWarm.overrideUsageHold!(active, null);
      assert.deepEqual(mutations, ["https://hub.test", "https://hub.test"]);
    }).pipe(
      Effect.provide(Layer.merge(layer, Layer.mock(Orchestrator.OrchestratorV2)({}))),
      Effect.scoped,
    );
  },
);

it("counts a hold the router stamped slightly before the turn as the turn's own", () => {
  const turnStartedAt = Date.parse("2026-11-03T13:00:05.000Z");
  const held: ClaudeKeepWarmHold = { ...hold, quotaWaitSince: "2026-11-03T13:00:02.000Z" };
  // The router's clock can trail this host's by seconds.
  assert.equal(ClaudeKeepWarm.routerHoldDeadline(held, turnStartedAt), Date.parse(hold.releaseAt));
  // A hold from well before the turn is an earlier turn's background request.
  assert.isNull(
    ClaudeKeepWarm.routerHoldDeadline(
      { ...held, quotaWaitSince: "2026-11-03T12:59:00.000Z" },
      turnStartedAt,
    ),
  );
});

it.effect(
  "rejects legacy writes, then confirms a permanent priority ceiling and restores it after reconnect",
  () => {
    const control = {
      status: 200,
      usageOverride: true,
      body: {
        usage_override: true,
        reset_release: false,
        held: [
          {
            session: "root",
            kind: "keep_warm",
            reason: "worker_cap",
            release_at: hold.releaseAt,
            reset_at: hold.resetAt,
            hold: { used: 0.784, line: 0.4 },
          },
        ],
      } as Record<string, unknown>,
    };
    const { requests, layer } = fixture(control);
    const id = "00000000-0000-4000-8000-000000000005";
    const thread = ThreadId.make(`${threadId}-1`);
    const run = Effect.gen(function* () {
      const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const stalled = fakeSession("root", 1);
      yield* keepWarm.register(stalled.session);
      yield* TestClock.adjust("30 seconds");
      const actions = yield* ClaudeKeepWarmActions.make;
      const input = {
        threadId: thread,
        action: "release",
        requestId: id,
        tier: "priority",
        scope: "overall",
        maxUsedPercent: 0,
        permanent: true,
      } as const;
      const retry = yield* Effect.flip(
        actions.run({ threadId: thread, action: "release", requestId: id, forMinutes: 10 }),
      );
      assert.include(retry.detail, "absolute expiresAt");
      const failure = yield* Effect.flip(actions.run(input));
      assert.include(failure.detail, "does not support");
      assert.isFalse(requests.some((r) => r.method === "POST"));
      control.body.reset_release = true;
      yield* actions.run(input);
      assert.deepEqual(requests.at(-1)?.body, {
        sessions: ["root"],
        override: true,
        request_id: id,
        tier: "priority",
        permanent: true,
        max_used_percent: 0,
        scope: "overall",
      });
      assert.deepInclude(stalled.shown.at(-1), {
        permanent: true,
        scope: "overall",
        maxUsedPercent: 0,
        tier: "priority",
      });
    });
    const restart = Effect.gen(function* () {
      const waiting = control.body.held;
      control.body.held = [];
      control.body.keep_warm_releases = [
        {
          session: "claude:root",
          override: true,
          permanent: true,
          tier: "priority",
          max_used_percent: 0,
          scope: "overall",
        },
      ];
      const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const stalled = fakeSession("root", 1);
      yield* keepWarm.register(stalled.session);
      yield* TestClock.adjust("30 seconds");
      assert.deepInclude(stalled.shown.at(-1), {
        released: true,
        permanent: true,
        tier: "priority",
        scope: "overall",
        maxUsedPercent: 0,
      });
      const releases = control.body.keep_warm_releases;
      control.body.keep_warm_releases = [releases, releases].flat();
      yield* TestClock.adjust("30 seconds");
      assert.isTrue((yield* stalled.session.turn).hold?.released);
      control.body.keep_warm_releases = [];
      control.status = 503;
      yield* TestClock.adjust("30 seconds");
      assert.isTrue((yield* stalled.session.turn).hold?.released);
      control.status = 200;
      yield* TestClock.adjust("30 seconds");
      assert.isNull((yield* stalled.session.turn).hold);
      // The thread's earlier session kept its copy, and another thread has its own release.
      const older = { session: "claude:older", override: true, permanent: true };
      control.body.keep_warm_releases = [
        releases,
        older,
        { ...older, session: "claude:another-thread" },
      ].flat();
      control.body.held = waiting;
      yield* TestClock.adjust("30 seconds");
      const capped = (yield* stalled.session.turn).hold!;
      assert.isTrue(capped.activeRelease);
      assert.isUndefined(capped.released);
      assert.include(
        ClaudeKeepWarm.describeKeepWarmHold(capped),
        "22% of the 5-hour limit is left. The router keeps the last 60% from agent-started work. Run now applies only up to 0% used across Claude accounts.",
      );
      const actions = yield* ClaudeKeepWarmActions.make;
      const before = requests.length;
      yield* actions.run({ threadId: thread, action: "restore" });
      const restored = (yield* stalled.session.turn).hold!;
      assert.isUndefined(restored.activeRelease);
      assert.isUndefined(restored.maxUsedPercent);
      // Run now straight after Turn off still knows which router holds the turn.
      yield* actions.run({ threadId: thread, action: "release", permanent: true });
      assert.deepEqual(
        requests
          .slice(before)
          .flatMap(({ method, body }) =>
            method === "GET" ? [] : [[method, (body as { sessions: unknown }).sessions]],
          ),
        [
          ["DELETE", ["older"]],
          ["DELETE", ["root"]],
          ["POST", ["root"]],
        ],
      );
    });
    const deps = Layer.merge(layer, threadSessions("older", "root"));
    return run.pipe(
      Effect.provide(deps),
      Effect.scoped,
      Effect.andThen(restart.pipe(Effect.provide(deps), Effect.scoped)),
    );
  },
);

// One schedule needed Run now until the reset in four runs in a row, each a new session.
it.effect("gives a thread's new session only the live release of its previous one", () => {
  const until = "2026-11-03T15:00:00Z";
  const capped = {
    override: true,
    tier: "priority",
    max_used_percent: 60,
    scope: "overall",
    current_reset: true,
    expires_at: until,
  };
  const { requests, layer } = fixture({
    status: 200,
    usageOverride: true,
    body: {
      usage_override: true,
      keep_warm_releases: [
        { session: "claude:capped", ...capped },
        { session: "claude:plain", expires_at: until },
        { session: "claude:permanent", override: true, tier: "full", permanent: true },
        { session: "claude:expired", ...capped, expires_at: "1969-12-31T23:59:00Z" },
        { session: "claude:switching", switch: true, expires_at: until },
        { session: "claude:released", ...capped },
      ],
    },
  });
  return Effect.gen(function* () {
    const { carryRelease } = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const carried = Effect.fnUntraced(function* (from: string, to = "next") {
      const before = requests.length;
      yield* carryRelease!({ threadId, from, to });
      return requests.slice(before).flatMap(({ method, body }) => {
        if (method === "GET") return [];
        const { request_id: _id, ...sent } = body as Record<string, unknown>;
        return [[method, sent]];
      });
    });
    assert.deepEqual(yield* carried("capped"), [
      [
        "POST",
        {
          sessions: ["next"],
          override: true,
          tier: "priority",
          expires_at: until,
          max_used_percent: 60,
          scope: "overall",
        },
      ],
    ]);
    // A plain cache-hold release never grows into a usage override.
    assert.deepEqual(yield* carried("plain"), [
      ["POST", { sessions: ["next"], expires_at: until }],
    ]);
    assert.deepEqual(yield* carried("permanent"), [
      ["POST", { sessions: ["next"], override: true, tier: "full", permanent: true }],
      ["DELETE", { sessions: ["permanent"] }],
    ]);
    for (const from of ["expired", "switching", "restored"]) {
      assert.deepEqual(yield* carried(from), []);
    }
    assert.deepEqual(yield* carried("capped", "released"), []);
  }).pipe(Effect.provide(layer));
});

it.effect("turns Run now off while no turn runs, for every session of that thread only", () => {
  const release = (session: string) => ({ session, permanent: true, override: true });
  const control: { status: number; body: object } = {
    status: 200,
    body: {
      keep_warm_releases: [
        ...["older", "claude:root", "claude:another-thread"].map(release),
        { ...release("root"), switch: true },
      ],
    },
  };
  const { requests, layer } = fixture(control);
  return Effect.gen(function* () {
    const actions = yield* ClaudeKeepWarmActions.make;
    const restore = actions.run({ threadId: ThreadId.make("idle-thread"), action: "restore" });
    yield* restore;
    assert.deepInclude(requests.at(-1), {
      method: "DELETE",
      body: { sessions: ["older", "root"] },
    });
    control.body = { keep_warm_releases: [release("another-thread")] };
    assert.equal((yield* Effect.flip(restore)).detail, "Run now is not on for this thread.");
    control.status = 503;
    assert.include((yield* Effect.flip(restore)).detail, "HTTP 503");
  }).pipe(Effect.provide(Layer.merge(layer, threadSessions("older", "root"))), Effect.scoped);
});

it.effect("turns Run now off when only the thread's earlier session still has it", () => {
  const { requests, layer } = fixture({
    status: 200,
    body: {
      usage_override: true,
      held: [
        {
          session: "root",
          kind: "keep_warm",
          release_at: hold.releaseAt,
          reset_at: hold.resetAt,
        },
      ],
      keep_warm_releases: [{ session: "claude:older", permanent: true, override: true }],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const { session } = fakeSession("root", 1);
    yield* keepWarm.register(session);
    yield* keepWarm.refresh!;
    assert.isNotNull((yield* session.turn).hold);
    const actions = yield* ClaudeKeepWarmActions.make;
    yield* actions.run({ threadId: ThreadId.make(`${threadId}-1`), action: "restore" });
    assert.deepInclude(requests.at(-1), { method: "DELETE", body: { sessions: ["older"] } });
  }).pipe(Effect.provide(Layer.merge(layer, threadSessions("older", "root"))), Effect.scoped);
});

it("knows a wait whose account has nothing left from the router's own row", () => {
  const spent = (row: Partial<NonNullable<Parameters<typeof routerHolds>[0]["held"]>[number]>) =>
    routerHolds({
      held: [
        {
          session: "root",
          kind: "keep_warm",
          release_at: hold.releaseAt,
          reset_at: hold.resetAt,
          ...row,
        },
      ],
    }).holds[0]?.accountSpent === true;
  assert.isTrue(spent({ reason: "capped", hold: { kind: "keep_warm", used: 0.996 } }));
  assert.isTrue(spent({ reason: "no_room", hold: { kind: "physical_exhaustion" } }));
  // The proxy already left the account out, so a release could only go to another one.
  assert.isTrue(spent({ reason: "excluded", hold: { kind: "keep_warm", used: 0.4 } }));
  const both = { session: "root", kind: "pin", release_at: hold.releaseAt, window: "5h and 7d" };
  assert.equal(routerHolds({ held: [both] }).holds[0]?.window, "7d");
  assert.isTrue(spent({ kind: "pin", reason: "proxy_excluded", hold: { kind: "pin_wait" } }));
  // Without a reset, the account can also be out for a missing sign-in.
  assert.isFalse(spent({ kind: "pin", reason: "excluded", reset_at: null }));
  // A forecast counts what running requests may still cost.
  assert.isFalse(spent({ reason: "no_room", hold: { kind: "admission_forecast", used: 1 } }));
  assert.isFalse(spent({ reason: "capped", hold: { kind: "keep_warm", used: 0.98 } }));
  assert.isFalse(spent({}));
  // The router labels every wait of a bound conversation this way, and it cannot move.
  assert.isFalse(
    spent({ reason: "account_bound", hold: { kind: "physical_exhaustion", used: 0.57 } }),
  );
  // At 100% no refresh can be sent, so the router lists the thread as a pin while its cache lives.
  assert.isTrue(
    spent({
      kind: "pin",
      cache: "warm",
      reason: "no_room",
      hold: { kind: "physical_exhaustion", used: 1 },
    }),
  );
  assert.isFalse(spent({ kind: "pin", cache: "warm", reason: "no_room", hold: { used: 0.6 } }));
  // A cold hold has no cache to lose, but Run now could only move it to another account.
  assert.isTrue(spent({ kind: "pin", cache: "cold", hold: { used: 1 } }));
  assert.isFalse(spent({ kind: "pin", cache: "cold", hold: { used: 0.98 } }));
});

it.effect("runs one hub account's held turns now and reports skips and failures", () => {
  const alias = "account-aaaaaaaaaaaaaaaa";
  const legacyAlias = "account-d35f1b129b54c235";
  const row = (session: string, account: string, extra: object = {}) => ({
    session,
    account,
    kind: "keep_warm",
    release_at: hold.releaseAt,
    reset_at: hold.resetAt,
    ...extra,
  });
  const control: Parameters<typeof fixture>[0] = {
    status: 200,
    body: {
      accounts: [
        { account: alias, provider: "claude", auth_index: "7", legacy_account: legacyAlias },
      ],
      held: [
        row("ready", alias),
        row("pinned", alias, { kind: "pin" }),
        row("other", "account-bbbbbbbbbbbbbbbb"),
        row("unknown-reset", alias, { reset_at: undefined }),
        row("legacy", legacyAlias),
      ],
    },
  };
  const { requests, layer } = fixture(control);
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const sessions = ["ready", "pinned", "other", "unknown-reset", "legacy"].map((session, index) =>
      fakeSession(session, index + 1),
    );
    for (const { session } of sessions) yield* keepWarm.register(session);
    const actions = yield* ClaudeKeepWarmActions.make;

    // Holds are read fresh, so a release works before the first poll. The routing view's current
    // alias also matches a hold the router still reports under its legacy alias.
    const result = yield* actions.releaseAccount({ sourceId: "hub", account: alias });
    assert.deepEqual(result.released, [
      ThreadId.make(`${threadId}-1`),
      ThreadId.make(`${threadId}-5`),
    ]);
    assert.deepEqual(
      result.skipped.map((entry) => entry.threadId),
      [ThreadId.make(`${threadId}-2`)],
    );
    assert.deepEqual(result.failed, [
      {
        threadId: ThreadId.make(`${threadId}-4`),
        detail: "The router has no upcoming reset time for this hold.",
      },
    ]);
    const posts = requests.filter((request) => request.method === "POST");
    assert.lengthOf(posts, 2);
    assert.deepInclude(posts[0]?.body as object, { sessions: ["ready"] });
    // Default expiry: each turn's own blocking reset.
    assert.deepInclude(sessions[0]!.shown.at(-1), { released: true, overrideUntil: hold.resetAt });
    // The other account's turn and the pin keep their holds.
    assert.isUndefined(sessions[2]!.shown.at(-1)?.released);
    assert.isUndefined(sessions[1]!.shown.at(-1)?.released);

    // Agents name the email; the router now lists the earlier releases and can override holds.
    // Overriding a pin that waits for its spent account would only hit that account's limit.
    Object.assign(control.body as object, {
      usage_override: true,
      pins: [{ session: "pinned", account: alias, stall: true }],
      keep_warm_releases: ["ready", "legacy"].map((session) => ({
        session: `claude:${session}`,
        current_reset: true,
        expires_at: hold.resetAt,
      })),
    });
    const byEmail = yield* actions.releaseAccount({ sourceId: "hub", account: WARM });
    assert.deepEqual(byEmail.released, []);
    assert.deepInclude(byEmail.skipped, {
      threadId: ThreadId.make(`${threadId}-1`),
      reason: "Already released.",
    });
    assert.deepInclude(byEmail.skipped, {
      threadId: ThreadId.make(`${threadId}-2`),
      reason: "This pin waits for its spent account. Allow fallback or switch it instead.",
    });

    // At its own limit, a release can only make the router move the thread, warm or cold.
    control.usageOverride = true;
    const holding = (used: number) => {
      control.body = {
        usage_override: true,
        accounts: [{ account: alias, provider: "claude", auth_index: "7" }],
        held: [
          row("other", alias, {
            kind: used < 1 ? "keep_warm" : "pin",
            cache: "warm",
            hold: { used },
          }),
          row("unknown-reset", alias, { kind: "pin", hold: { used } }),
        ],
      };
    };
    holding(1);
    const usedUp = yield* actions.releaseAccount({ sourceId: "hub", account: alias });
    assert.deepEqual(usedUp.released, []);
    assert.deepEqual(
      usedUp.skipped.map((entry) => entry.threadId),
      [ThreadId.make(`${threadId}-3`), ThreadId.make(`${threadId}-4`)],
    );
    assert.include(usedUp.skipped[0]?.reason, "at its limit");

    // The same for one thread, even when its account ran out only after the hold was shown.
    holding(0.96);
    yield* keepWarm.refresh!;
    const waiting = (yield* sessions[2]!.session.turn).hold;
    holding(1);
    const sent = requests.filter((request) => request.method === "POST").length;
    const refused = yield* Effect.flip(
      actions.run({ threadId: ThreadId.make(`${threadId}-3`), action: "release", permanent: true }),
    );
    assert.include(refused.detail, "at its limit");
    // Also while the router lists no row, because it is placing the request again.
    yield* keepWarm.refresh!;
    Object.assign(control.body as object, { held: [] });
    const unlisted = yield* Effect.flip(
      actions.run({ threadId: ThreadId.make(`${threadId}-3`), action: "release", permanent: true }),
    );
    assert.include(unlisted.detail, "at its limit");
    assert.lengthOf(
      requests.filter((request) => request.method === "POST"),
      sent,
    );
    holding(0.96);
    yield* keepWarm.refresh!;
    assert.deepEqual((yield* sessions[2]!.session.turn).hold, waiting);
    yield* actions.run({
      threadId: ThreadId.make(`${threadId}-3`),
      action: "release",
      permanent: true,
    });
    assert.isTrue((yield* sessions[2]!.session.turn).hold?.released);

    const unknownHub = yield* Effect.flip(
      actions.releaseAccount({ sourceId: "elsewhere", account: alias }),
    );
    assert.equal(
      unknownHub.detail,
      "Could not read this hub's held requests. Nothing was released.",
    );
    control.status = 503;
    const unread = yield* Effect.flip(actions.releaseAccount({ sourceId: "hub", account: alias }));
    assert.equal(unread.detail, "Could not read this hub's held requests. Nothing was released.");
  }).pipe(Effect.provide(Layer.merge(layer, threadSessions())), Effect.scoped);
});

// https://github.com/Alb11747/t3code/issues/241
it.effect("skips a thread whose hold moved to another account during an account's Run now", () => {
  const held = [1, 2].map((index) => {
    const { session } = fakeSession(`session-${index}`, index);
    return { threadId: ThreadId.make(`${threadId}-${index}`), session, hub: hubOn("account-a") };
  });
  const sent: Array<string> = [];
  return Effect.gen(function* () {
    for (const { session } of held) {
      yield* session.show(yield* session.turn, { ...hold, account: "a@example.com" });
    }
    const actions = yield* ClaudeKeepWarmActions.make;
    const result = yield* actions.releaseAccount({ sourceId: "hub", account: "a@example.com" });
    assert.deepEqual(sent, ["session-1"]);
    assert.deepEqual(result.released, [held[0]!.threadId]);
    assert.deepEqual(result.skipped, [
      { threadId: held[1]!.threadId, reason: "This thread no longer waits for this account." },
    ]);
  }).pipe(
    Effect.provide(threadSessions()),
    Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
      register: () => Effect.void,
      forget: Effect.void,
      find: Effect.fnUntraced(function* (id) {
        const entry = held.find(({ threadId }) => threadId === id)!;
        const turn = yield* entry.session.turn;
        return { session: entry.session, turn: { ...turn, hold: turn.hold! }, hub: entry.hub };
      }),
      refresh: Effect.forEach(held, ({ threadId, session, hub }) =>
        Effect.map(session.turn, (turn) => ({
          threadId,
          session: turn.session,
          hold: turn.hold!,
          hub,
        })),
      ).pipe(Effect.map((turns) => ({ read: ["hub"], turns }))),
      overrideUsageHold: Effect.fnUntraced(function* (turn) {
        sent.push(turn.session);
        const other = held[1]!;
        other.hub = hubOn("account-b");
        yield* other.session.show(yield* other.session.turn, { ...hold, account: "b@example.com" });
      }),
    }),
  );
});

const hubOn = (alias: string) => ({ sourceId: "hub", url: "https://hub.test", alias });

// The router ends a cold delegate's turn, so no waiting request was left to release.
it.effect.each([
  { refusal: "Quota admission deferred", outcome: "runs" },
  { refusal: "Quota admission deferred", outcome: "cannot resume" },
  { refusal: "Usage limit reached", outcome: "is refused" },
] as const)("Run now on a turn refused with '$refusal' $outcome", ({ refusal, outcome }) => {
  const control = {
    status: 200,
    usageOverride: true,
    body: { usage_override: true, held: [], keep_warm_releases: [{ session: "root" }] },
  };
  const { requests, layer } = fixture(control);
  const at = DateTime.makeUnsafe(0);
  const resetAt = "2026-11-03T15:00:00.000Z";
  const runId = RunId.make("refused-run");
  const thread = {
    modelSelection: {},
    archivedAt: null,
    settledOverride: null,
    snoozedUntil: DateTime.makeUnsafe("2026-11-04T15:00:00Z"),
  };
  const failure = {
    class: "usage_limit",
    code: "router_work_quota_pause",
    message: `${refusal} (5h); resets at ${resetAt}. Retry after this reset.`,
    resetAt,
  };
  const dispatched: Array<OrchestrationV2ServerCommand> = [];
  const orchestrator = Layer.mock(Orchestrator.OrchestratorV2)({
    getThreadRecords: () =>
      Effect.succeed({
        thread,
        runs: [{ id: runId, status: "failed", rootNodeId: "node", startedAt: at, requestedAt: at }],
        turnItems: [
          { type: "error", status: "failed", runId, nodeId: "node", updatedAt: at, failure },
        ],
      } as never),
    resolveMessageProviderThread: () =>
      Effect.succeed({ nativeThreadRef: { nativeId: "root" } } as never),
    dispatch: (command) =>
      Effect.suspend(() => {
        dispatched.push(command);
        return outcome === "cannot resume"
          ? Effect.fail({ message: "A question is still open." } as never)
          : Effect.succeed({ storedEvents: [] } as never);
      }),
  });
  return Effect.gen(function* () {
    const actions = yield* ClaudeKeepWarmActions.make;
    const run = actions.run({ threadId, action: "release", untilReset: true });
    const posts = () => requests.filter(({ method }) => method === "POST");
    if (outcome === "cannot resume") {
      assert.include((yield* Effect.flip(run)).detail, "still open");
      assert.deepInclude(requests.at(-1), { method: "DELETE", body: { sessions: ["root"] } });
      return;
    }
    if (outcome === "is refused") {
      assert.include((yield* Effect.flip(run)).detail, "at its limit");
      assert.lengthOf(posts(), 0);
      assert.lengthOf(dispatched, 0);
      return;
    }
    yield* run;
    // No request waits, so the router could not work out "until the reset" itself.
    assert.lengthOf(posts(), 1);
    assert.deepInclude(posts()[0]!.body, {
      sessions: ["root"],
      override: true,
      expires_at: resetAt,
    });
    const [update, wake] = dispatched;
    // The user's own snooze would hold the continuation back until it ends.
    assert.equal(wake?.type, "thread.unsnooze");
    assert.lengthOf(dispatched, 2);
    if (update?.type !== "thread.metadata.update") throw new Error("Recovery was not updated");
    // Limit recovery takes over from here: it continues this run now, and once per update.
    const continuation = limitRecoveryCommand(
      {
        ...thread,
        snoozedUntil: null,
        id: threadId,
        status: "failed",
        lastErrorClass: "usage_limit",
        latestRunId: runId,
        latestRunCompletedAt: at,
        usageLimitResetAt: resetAt,
        pendingRuntimeRequest: null,
        routerQuotaPause: true,
        limitRecovery: update.limitRecovery,
      } as never,
      false,
      0,
    );
    assert.equal(continuation?.type, "message.dispatch");
  }).pipe(Effect.provide(Layer.merge(layer, orchestrator)), Effect.scoped);
});

it.effect("changes a running Run now in one step and then ends its older copies", () => {
  const running = {
    override: true,
    tier: "priority",
    max_used_percent: 60,
    scope: "overall",
    expires_at: hold.releaseAt,
  };
  const control = {
    status: 200,
    usageOverride: true,
    conflict: true,
    body: {
      usage_override: true,
      held: [],
      keep_warm_releases: ["claude:root", "claude:older"].map((session) => ({
        session,
        ...running,
      })),
    },
  };
  const { requests, layer } = fixture(control);
  const thread = ThreadId.make(`${threadId}-1`);
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const { session, shown } = fakeSession("root", 1);
    yield* keepWarm.register(session);
    yield* TestClock.adjust("30 seconds");
    // No request waits, so only the release says which router has it.
    const before = (yield* session.turn).hold;
    assert.deepInclude(before, { released: true, maxUsedPercent: 60, tier: "priority" });
    const actions = yield* ClaudeKeepWarmActions.make;
    const vague = yield* Effect.flip(actions.run({ threadId: thread, action: "release" }));
    assert.include(vague.detail, "already on");

    const change = {
      threadId: thread,
      action: "release",
      requestId: "00000000-0000-4000-8000-000000000006",
      expiresAt: hold.resetAt,
      tier: "full",
      maxUsedPercent: 95,
      scope: "account",
    } as const;
    const updates = shown.length;
    yield* Effect.flip(actions.run(change));
    assert.lengthOf(shown, updates);
    assert.deepEqual((yield* session.turn).hold, before);

    control.conflict = false;
    const sent = requests.length;
    yield* actions.run(change);
    assert.deepEqual(
      requests
        .slice(sent)
        .flatMap(({ method, body }) => (method === "GET" ? [] : [[method, body]])),
      [
        [
          "POST",
          {
            sessions: ["root"],
            override: true,
            request_id: change.requestId,
            tier: "full",
            expires_at: hold.resetAt,
            max_used_percent: 95,
            scope: "account",
          },
        ],
        ["DELETE", { sessions: ["older"] }],
      ],
    );
    assert.lengthOf(shown, updates + 1);
    assert.deepInclude(shown.at(-1), {
      released: true,
      overrideUntil: hold.resetAt,
      tier: "full",
      maxUsedPercent: 95,
      scope: "account",
    });
    // Without a ceiling, nothing of the old one stays.
    yield* actions.run({ threadId: thread, action: "release", permanent: true });
    const permanent = (yield* session.turn).hold!;
    assert.isTrue(permanent.permanent);
    assert.isUndefined(permanent.overrideUntil);
    assert.isUndefined(permanent.maxUsedPercent);
  }).pipe(Effect.provide(Layer.merge(layer, threadSessions("older", "root"))), Effect.scoped);
});

it.effect("finishes moving a permanent release before turning it off", () => {
  const { layer, requests } = fixture({
    status: 200,
    delaySecondRead: true,
    usageOverride: true,
    body: {
      usage_override: true,
      keep_warm_releases: [{ session: "old", permanent: true, override: true }],
    },
  });
  return Effect.gen(function* () {
    const service = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const actions = yield* ClaudeKeepWarmActions.make;
    const move = yield* Effect.forkChild(
      service.carryRelease!({ threadId, from: "old", to: "next" }),
    );
    yield* TestClock.adjust("100 millis");
    const stop = yield* Effect.forkChild(actions.run({ threadId, action: "restore" }));
    yield* TestClock.adjust("1 second");
    yield* Fiber.join(move);
    yield* Fiber.join(stop);
    assert.deepEqual(
      requests.filter((r) => r.method !== "GET").map((r) => r.method),
      ["POST", "DELETE", "DELETE"],
    );
  }).pipe(Effect.provide(Layer.merge(layer, threadSessions("old", "next"))), Effect.scoped);
});

it.effect("skips an account release when the final read shows a different account", () => {
  let reads = 0;
  const alias = "account-aaaaaaaaaaaaaaaa";
  const { layer, requests } = fixture({
    status: 200,
    body: {
      get held() {
        return [
          {
            session: "moved",
            account: ++reads === 1 ? alias : "account-bbbbbbbbbbbbbbbb",
            kind: "keep_warm",
            release_at: hold.releaseAt,
            reset_at: hold.resetAt,
          },
        ];
      },
    },
  });
  return Effect.gen(function* () {
    const service = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    yield* service.register(fakeSession("moved", 1).session);
    const actions = yield* ClaudeKeepWarmActions.make;
    const result = yield* actions.releaseAccount({ sourceId: "hub", account: alias });
    assert.lengthOf(result.skipped, 1);
    assert.isFalse(requests.some((r) => r.method === "POST"));
  }).pipe(Effect.provide(Layer.merge(layer, threadSessions("moved"))), Effect.scoped);
});
it.effect("clears the adapter's remembered release after an idle restore", () => {
  const control = {
    status: 200,
    body: { keep_warm_releases: [{ session: "idle", permanent: true }] },
  };
  const { layer } = fixture(control);
  return Effect.gen(function* () {
    const service = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const { session } = fakeSession("idle", 1);
    const adapter = {
      ...session,
      show: (turn, next) => (next ? session.show(turn, next) : Effect.void),
    } satisfies ClaudeKeepWarm.ClaudeKeepWarmSession;
    yield* Effect.scoped(service.register(adapter).pipe(Effect.andThen(service.refresh!)));
    const turn = yield* session.turn;
    assert.isTrue(turn.hold?.released);
    const actions = yield* ClaudeKeepWarmActions.make;
    yield* actions.run({ threadId: turn.threadId, action: "restore" });
    control.body.keep_warm_releases = [];
    yield* service.register(adapter);
    yield* service.refresh!;
    assert.isNull((yield* session.turn).hold);
  }).pipe(Effect.provide(Layer.merge(layer, threadSessions("idle"))), Effect.scoped);
});
