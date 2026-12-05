import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ClaudeKeepWarmActionError,
  MessageId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderTurnId,
  RouterAccountAlias,
  RunId,
  SecretProviderId,
  ThreadId,
  UsageLimitSourceId,
  type ClaudeKeepWarmHold,
  type OrchestrationV2ServerCommand,
  type SettingsSecretValue,
} from "@t3tools/contracts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as ClaudeKeepWarmActions from "../orchestration-v2/ClaudeKeepWarmActions.fork.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ServerSettings from "../serverSettings.ts";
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
    Effect.sync(() => {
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
      const overrideResponse = control.usageOverride
        ? {
            usage_override: true,
            keep_warm_releases:
              body?.override === true && !control.unconfirmed
                ? [{ session: `claude:${body.sessions[0]}`, override: true }]
                : [],
          }
        : {};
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
                : Response.json(control.body, { status: control.status }),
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
          account: "account-d35f1b129b54c235",
          root_request: true,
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

it.effect("shows the session's earliest keep-warm hold, with one control read per interval", () => {
  const { requests, layer } = fixture(
    {
      status: 200,
      body: {
        pins: [],
        held: [
          // A provider stall steer's hold is not the thread's choice, and that steer is going away.
          {
            session: "root",
            kind: "pin",
            control: "steer",
            release_at: "2026-11-03T13:00:00Z",
            window: "5h",
          },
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
    assert.deepEqual(first.shown, [{ ...hold, account: WARM }]);
    assert.deepEqual(second.shown, [null]);
    assert.deepEqual(
      requests.map((request) => request.path),
      ["/v0/management/control", "/v0/management/auth-files"],
    );
    const found = yield* keepWarm.find(ThreadId.make(`${threadId}-1`));
    assert.deepEqual(found?.turn.hold, { ...hold, account: WARM });
    yield* keepWarm.release("root", hold.resetAt);
    assert.lengthOf(requests, 3);
    assert.deepInclude(requests.at(-1), {
      method: "POST",
      path: "/v0/management/control/keep-warm",
    });
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect("preserves a wait through a failed router read", () => {
  const control = {
    status: 200,
    body: {
      held: [
        {
          session: "review",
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
    const waiting = fakeSession("review", 1);
    yield* keepWarm.register(waiting.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(waiting.shown, [hold]);
    control.status = 500;
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(waiting.shown, [hold]);
    control.status = 200;
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(waiting.shown, [hold, hold]);
    control.body.held = [];
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(waiting.shown, [hold, hold, null]);
  }).pipe(Effect.scoped, Effect.provide(layer));
});

it.effect("decodes the router's refresh and cache expiry independently", () => {
  const { layer } = fixture({
    status: 200,
    body: {
      held: [
        {
          session: "review",
          kind: "keep_warm",
          cache: "warm",
          refresh: "none",
          cache_expires_at: hold.releaseAt,
          reason: "no_room",
          release_at: hold.releaseAt,
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const waiting = fakeSession("review", 1);
    yield* keepWarm.register(waiting.session);
    const turn = (yield* waiting.session.turn)!;
    yield* TestClock.adjust("30 seconds");
    assert.deepInclude(waiting.shown[0], {
      cache: "warm",
      refresh: "none",
      cacheExpiresAt: hold.releaseAt,
      releaseAt: hold.releaseAt,
      resetUnknown: true,
      releaseBlocked: true,
    });
    const actions = yield* ClaudeKeepWarmActions.make.pipe(
      Effect.provide([
        Layer.mock(Orchestrator.OrchestratorV2)({}),
        Layer.mock(ThreadAccountService.ThreadAccounts)({}),
      ]),
    );
    const blocked = yield* Effect.result(
      actions.run({ threadId: turn.threadId, action: "release" }),
    );
    assert.isTrue(Result.isFailure(blocked));
    if (Result.isFailure(blocked)) assert.include(blocked.failure.message, "cannot refresh it");
  }).pipe(Effect.scoped, Effect.provide(layer));
});

it.effect(
  "attributes a 0.69.1 non-refreshing warm-origin pin to a launch only with root proof and an account",
  () => {
    const row = {
      session: "root",
      account: "account-d35f1b129b54c235",
      since: "2026-11-03T13:00:01Z",
      release_at: hold.releaseAt,
      reset_at: hold.resetAt,
      window: "5h",
      kind: "pin",
      reason: "excluded",
      hold: { kind: "keep_warm", rule: "keep_warm.excluded" },
      cache: "warm",
      refresh: "none",
      root_request: undefined as boolean | undefined,
    };
    const control = { status: 200, body: { plugin: { version: "0.69.1" }, held: [row] } };
    const { layer } = fixture(control);
    return Effect.gen(function* () {
      const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const startedAt = Date.parse("2026-11-03T13:00:00Z");
      const waiting = fakeSession(row.session, 1, startedAt);
      const other = fakeSession("another-root", 2, startedAt);
      yield* keepWarm.register(waiting.session);
      yield* keepWarm.register(other.session);
      const turn = (yield* waiting.session.turn)!;
      const check = keepWarm.checkStartupHold!;
      assert.isTrue(yield* check(turn.threadId, turn.runId));
      assert.isEmpty(waiting.shown);

      yield* TestClock.adjust("30 seconds");
      const sessionHold = waiting.shown.at(-1)!;
      assert.include(sessionHold, {
        quotaWaitSince: "2026-11-03T13:00:01.000Z",
        quotaWaitSessionOnly: true,
      });
      assert.isFalse(ClaudeKeepWarm.routerHoldFollowsTurn(sessionHold, startedAt));
      assert.isNull(ClaudeKeepWarm.routerHoldDeadline(sessionHold, startedAt));
      assert.match(ClaudeKeepWarm.describeKeepWarmHold(sessionHold), /^Waiting/);

      control.body.held = [{ ...row, account: "", root_request: true }];
      yield* keepWarm.forget;
      assert.isTrue(yield* check(turn.threadId, turn.runId));

      control.body.held = [{ ...row, root_request: true }];
      yield* keepWarm.forget;
      assert.isFalse(yield* check(turn.threadId, turn.runId));
      const rootHold = waiting.shown.at(-1)!;
      assert.isTrue(ClaudeKeepWarm.routerHoldFollowsTurn(rootHold, startedAt));
      assert.equal(rootHold.account, WARM);
      assert.include(ClaudeKeepWarm.routerHoldOutcome(turn.threadId, rootHold), {
        state: "held",
        waitStatus: "waiting",
      });
      assert.isEmpty(other.shown.filter((item) => item !== null));

      control.body.held = [{ ...row, root_request: true, cache: "cold" }];
      yield* keepWarm.forget;
      yield* check(turn.threadId, turn.runId);
      assert.match(ClaudeKeepWarm.describeKeepWarmHold(waiting.shown.at(-1)!), /^Held/);
    }).pipe(Effect.scoped, Effect.provide(layer));
  },
);

it.effect.each([
  {
    version: "0.69.2",
    kind: "keep_warm",
    refresh: "scheduled",
    reason: "reserve",
  },
  { version: "0.28.0", kind: "keep_warm", refresh: undefined, reason: undefined },
  { version: "0.47.1", kind: "pin", refresh: undefined, reason: "paced_session" },
] as const)(
  "requires root evidence to attribute a refreshing wait on router $version to the launch",
  ({ version, kind, refresh, reason }) => {
    const root = {
      session: "parent",
      account: "account-d35f1b129b54c235",
      kind,
      refresh,
      reason,
      since: "2026-11-03T13:00:01Z",
      release_at: hold.releaseAt,
      reset_at: hold.resetAt,
      root_request: true,
    };
    const child = {
      ...root,
      root_request: false,
      since: "2026-11-03T13:00:02Z",
      release_at: "2026-11-03T13:50:00Z",
    };
    const control = { status: 200, body: { plugin: { version }, held: [child] } };
    return Effect.gen(function* () {
      const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const startedAt = Date.parse("2026-11-03T13:00:00Z");
      const parent = fakeSession(root.session, 1, startedAt);
      yield* keepWarm.register(parent.session);
      const { threadId, runId } = (yield* parent.session.turn)!;
      const check = keepWarm.checkStartupHold!;
      assert.isTrue(yield* check(threadId, runId));
      assert.isEmpty(parent.shown);

      yield* TestClock.adjust("30 seconds");
      const childHold = parent.shown.at(-1)!;
      assert.include(childHold, {
        quotaWaitSince: "2026-11-03T13:00:02.000Z",
        quotaWaitSessionOnly: true,
      });
      assert.match(ClaudeKeepWarm.describeKeepWarmHold(childHold), /^Stalled/);
      assert.isFalse(ClaudeKeepWarm.routerHoldFollowsTurn(childHold, startedAt));
      assert.isNull(ClaudeKeepWarm.routerHoldDeadline(childHold, startedAt));

      control.body.held = [child, root];
      yield* keepWarm.forget;
      assert.isFalse(yield* check(threadId, runId));
      const rootHold = parent.shown.at(-1)!;
      assert.equal(rootHold.releaseAt, hold.releaseAt);
      assert.isTrue(ClaudeKeepWarm.routerHoldFollowsTurn(rootHold, startedAt));
      assert.include(ClaudeKeepWarm.routerHoldOutcome(threadId, rootHold), {
        state: "held",
        waitStatus: "stalled",
      });
    }).pipe(Effect.scoped, Effect.provide(fixture(control).layer));
  },
);

it.effect("keeps the weekly window of a paced session's keep-warm hold", () => {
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
          reason: "paced_session",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const paced = fakeSession("root", 1);
    yield* keepWarm.register(paced.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(paced.shown, [{ ...hold, paced: true, window: "7d" }]);
    assert.include(ClaudeKeepWarm.describeKeepWarmHold({ ...hold, window: "7d" }), "weekly limit");
  }).pipe(Effect.provide(layer), Effect.scoped);
});

// Router 0.47.1 reports a warm paced session as a pin; it is still a keep-warm stall, not a wait.
it.effect("shows a paced session's pin hold as a keep-warm stall", () => {
  const { layer } = fixture({
    status: 200,
    body: {
      plugin: { version: "0.47.1" },
      held: [
        {
          session: "root",
          kind: "pin",
          release_at: "2026-11-03T13:59:00Z",
          reset_at: "2026-11-03T15:00:00Z",
          window: "7d",
          reason: "paced_session",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const paced = fakeSession("root", 1);
    yield* keepWarm.register(paced.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(paced.shown, [{ ...hold, paced: true, window: "7d" }]);
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect("shows a stall pin's hold as a pin hold, ahead of the session's keep-warm hold", () => {
  const { layer } = fixture({
    status: 200,
    body: {
      plugin: { version: "0.28.0" },
      held: [
        {
          session: "root",
          kind: "keep_warm",
          release_at: "2026-11-03T13:30:00Z",
          reset_at: "2026-11-03T15:00:00Z",
        },
        // A native subagent's request held under its parent's pin reports the parent's session.
        {
          session: "root",
          account: "account-d35f1b129b54c235",
          kind: "pin",
          since: "2026-11-03T13:00:00Z",
          release_at: "2026-11-03T13:59:00Z",
          reset_at: "2026-11-03T15:00:20Z",
          // Pausing records the weekly window this hold waits for, not the 5-hour one.
          window: "7d",
        },
        // An excluded account has no reset.
        {
          session: "excluded",
          account: "account-d35f1b129b54c235",
          release_at: "2026-11-03T13:40:00Z",
          window: "unknown",
          reason: "excluded",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const pinned = fakeSession("root", 1);
    const excluded = fakeSession("excluded", 2);
    yield* keepWarm.register(pinned.session);
    yield* keepWarm.register(excluded.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(pinned.shown, [
      {
        kind: "pin",
        account: WARM,
        releaseAt: "2026-11-03T13:59:00.000Z",
        resetAt: "2026-11-03T15:00:20.000Z",
        window: "7d",
      },
    ]);
    assert.deepEqual(excluded.shown, [
      {
        kind: "pin",
        account: WARM,
        releaseAt: "2026-11-03T13:40:00.000Z",
        resetAt: "2026-11-03T13:40:00.000Z",
        resetUnknown: true,
        refresh: "none",
        releaseBlocked: true,
      },
    ]);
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
      ...(reason === "short_cap" ? { reason } : { protectedReserve: true as const }),
      account: WARM,
      releaseAt: "2026-11-03T13:05:00.000Z",
      resetAt: "2026-11-03T15:00:00.000Z",
      quotaWaitSince: "2026-11-03T13:00:00.000Z",
    } as const;
    assert.deepEqual(capped.shown, [shown]);
    const notice = ClaudeKeepWarm.describeKeepWarmHold(shown);
    assert.include(notice, explanation);
    assert.include(notice, shown.resetAt);
    assert.notInclude(notice, "set to wait");
  }).pipe(Effect.provide(layer), Effect.scoped);
});

// Router 0.56.0 worker pacing held claude1 at 26% of its week (2026-11-30): T3 showed a wait
// for the weekly reset six days out, on threads that were not set to wait for the account.
it.effect("shows a worker pace hold as paced until the account is back on pace", () => {
  const pacedUntil = "2026-11-04T02:29:13Z";
  const { layer } = fixture({
    status: 200,
    body: {
      plugin: { version: "0.56.1" },
      held: [
        {
          session: "cold",
          account: "account-d35f1b129b54c235",
          since: "2026-11-03T13:00:00Z",
          release_at: "2026-11-03T13:05:00Z",
          window: "7d",
          reset_at: "2026-11-09T09:00:00Z",
          kind: "pin",
          reason: "worker_pace",
          root_request: true,
          paced_until: pacedUntil,
          cache: "cold",
        },
        {
          session: "warm",
          account: "account-d35f1b129b54c235",
          since: "2026-11-03T13:00:00Z",
          release_at: "2026-11-03T13:59:00Z",
          window: "7d",
          reset_at: "2026-11-09T09:00:00Z",
          kind: "keep_warm",
          reason: "worker_pace",
          root_request: true,
          paced_until: pacedUntil,
          cache: "warm",
        },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const cold = fakeSession("cold", 1);
    const warm = fakeSession("warm", 2);
    yield* keepWarm.register(cold.session);
    yield* keepWarm.register(warm.session);
    yield* TestClock.adjust("30 seconds");
    const wait = {
      kind: "pin",
      cache: "cold",
      paced: true,
      account: WARM,
      releaseAt: "2026-11-03T13:05:00.000Z",
      resetAt: "2026-11-04T02:29:13.000Z",
      quotaWaitSince: "2026-11-03T13:00:00.000Z",
      window: "7d",
    } as const;
    assert.deepEqual(cold.shown, [wait]);
    const waiting = ClaudeKeepWarm.describeKeepWarmHold(wait);
    assert.include(waiting, "ahead of its usage pace");
    assert.notInclude(waiting, "set to wait");
    const stall = {
      cache: "warm",
      paced: true,
      account: WARM,
      releaseAt: "2026-11-03T13:59:00.000Z",
      resetAt: "2026-11-04T02:29:13.000Z",
      quotaWaitSince: "2026-11-03T13:00:00.000Z",
      window: "7d",
    } as const;
    assert.deepEqual(warm.shown, [stall]);
    const stalling = ClaudeKeepWarm.describeKeepWarmHold(stall);
    assert.include(stalling, "ahead of its usage pace");
    assert.notInclude(stalling, "nearly out");
  }).pipe(Effect.provide(layer), Effect.scoped);
});

it.effect("trusts an older router's unmarked hold only where it lists a stall pin", () => {
  const { layer } = fixture({
    status: 200,
    body: {
      plugin: { version: "0.26.0" },
      pins: [{ session: "claude:pinned", account: "account-d35f1b129b54c235", stall: true }],
      held: [
        // Before 0.27.0 a stall steer's hold looks the same, so an unpinned session's is one.
        {
          session: "steered",
          release_at: "2026-11-03T13:40:00Z",
          reset_at: "2026-11-03T15:00:00Z",
        },
        { session: "pinned", release_at: "2026-11-03T13:40:00Z", reset_at: "2026-11-03T15:00:00Z" },
      ],
    },
  });
  return Effect.gen(function* () {
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const steered = fakeSession("steered", 1);
    const pinned = fakeSession("pinned", 2);
    yield* keepWarm.register(steered.session);
    yield* keepWarm.register(pinned.session);
    yield* TestClock.adjust("30 seconds");
    assert.deepEqual(steered.shown, [null]);
    // Such a router keeps a held request on its old pin, so a change must restart the turn.
    assert.deepEqual(pinned.shown, [
      {
        kind: "pin",
        account: WARM,
        waitingForAccount: true,
        releaseAt: "2026-11-03T13:40:00.000Z",
        resetAt: "2026-11-03T15:00:00.000Z",
        staysOnPinChange: true,
      },
    ]);
  }).pipe(Effect.provide(layer), Effect.scoped);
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

    yield* actions.run({ threadId: stalledThread, action: "release" });
    assert.deepInclude(requests.at(-1), {
      method: "POST",
      path: "/v0/management/control/keep-warm",
      body: { sessions: ["root"], expires_at: hold.resetAt },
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

    // A switch succeeds once the router no longer holds the conversation.
    const switchAccount = Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(
        Effect.result(actions.run({ threadId: stalledThread, action: "switch" })),
      );
      yield* TestClock.adjust("1 second");
      return yield* Fiber.join(fiber);
    });
    const held = control.body;
    control.body = { held: [] };
    assert.isTrue(Result.isSuccess(yield* switchAccount));
    assert.deepInclude(requests.at(-2), {
      method: "POST",
      body: { sessions: ["root"], expires_at: hold.resetAt, switch: true },
    });
    assert.deepEqual(stalled.shown.at(-1), null);

    // Still held afterwards: no account could take it, so the switch is withdrawn.
    control.body = held;
    yield* TestClock.adjust("30 seconds");
    const full = yield* switchAccount;
    assert.equal(
      Result.isFailure(full) && full.failure.detail,
      "No other Claude account can take this conversation right now.",
    );
    assert.deepInclude(requests.at(-1), { method: "DELETE", body: { sessions: ["root"] } });
    assert.deepEqual(stalled.shown.at(-1), hold);

    // A switch the router cannot confirm or cancel says so instead of reporting success.
    control.status = 500;
    control.failDelete = true;
    const unconfirmed = yield* switchAccount;
    assert.equal(
      Result.isFailure(unconfirmed) && unconfirmed.failure.detail,
      "Could not confirm that the conversation switched accounts. The switch could not be cancelled, so the conversation may still move later.",
    );
    control.status = 200;

    // The router's 409: the conversation has no hold it may move.
    control.conflict = true;
    const refused = yield* Effect.flip(actions.run({ threadId: stalledThread, action: "switch" }));
    assert.equal(refused.detail, "This conversation cannot switch accounts right now.");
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
  { action: "release", set: { account: WARM, stall: false, stallResumesAt: hold.resetAt } },
  {
    action: "stop_waiting",
    resetUnknown: true,
    set: { account: WARM, stall: false, stallResumesAt: "1970-01-01T01:00:30.000Z" },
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
  { action: "release", reserve: true, error: "usage reserve" },
  { action: "compact", shortCap: true, error: "short-session cap" },
  { action: "pause", shortCap: true, paused: true },
  // Pacing holds a thread that waits for the account; one that does not could already move.
  {
    action: "stop_waiting",
    paced: true,
    waits: true,
    set: { account: WARM, stall: false, stallResumesAt: hold.resetAt },
  },
  { action: "stop_waiting", paced: true, error: "The pin does not wait" },
  { action: "release", paced: true, error: "The pin does not wait" },
  { action: "release", paced: true, coldPacedSession: true, error: "The pin does not wait" },
  { action: "compact", paced: true, error: "ahead of its usage pace" },
  { action: "pause", paced: true, paused: true },
  {
    action: "pause",
    shortCap: true,
    resetUnknown: true,
    error: "You can switch accounts.",
  },
] as const)("maps $action on a pin hold (short cap: $shortCap, paced: $paced)", (row) => {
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
          stall:
            !("fallbackPin" in row || "reserve" in row || "shortCap" in row) &&
            (!("paced" in row) || "waits" in row),
        },
      ],
      held: [
        {
          session: "root",
          account: "account-d35f1b129b54c235",
          kind: "pin",
          ...("shortCap" in row ? { reason: "short_cap" } : {}),
          ...("reserve" in row ? { reason: "protected_reserve" } : {}),
          ...("paced" in row
            ? {
                reason: "coldPacedSession" in row ? "paced_session" : "worker_pace",
                paced_until: hold.resetAt,
              }
            : {}),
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
              steer: null,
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
  { reason: "worker_pace", kind: "pin" },
  { reason: "paced_session", kind: "keep_warm" },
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
      pins: [
        {
          session: "root",
          account: "account-d35f1b129b54c235",
          // A generic pin without a policy reason and a waiting pin would indicate exhaustion.
          stall: row.reason !== undefined || row.kind !== "pin",
        },
      ],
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
      ...("timing" in row ? row.timing : {}),
    });
    const expiry = "expiry" in row ? row.expiry : "1970-01-01T00:30:30.000Z";
    assert.deepInclude(stalled.shown.at(-1), { released: true, overrideUntil: expiry });
    yield* actions.run({ threadId: stalledThread, action: "restore" });
    assert.deepEqual(
      requests.filter((request) => request.method !== "GET"),
      [
        {
          method: "POST",
          path: "/v0/management/control/keep-warm",
          body: { sessions: ["root"], override: true, expires_at: expiry },
        },
        {
          method: "DELETE",
          path: "/v0/management/control/keep-warm",
          body: { sessions: ["root"] },
        },
      ],
    );
    assert.isNull(yield* keepWarm.find(stalledThread));
  }).pipe(
    Effect.provide(Layer.merge(layer, Layer.mock(Orchestrator.OrchestratorV2)({}))),
    Effect.scoped,
  );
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
      const refusal = yield* Effect.flip(actions.run(input));
      assert.include(refusal.detail, "did not confirm");
      assert.deepEqual(stalled.shown.at(-1), shown);
      control.unconfirmed = false;
      yield* actions.run(input);
      assert.deepEqual(mutations, ["https://hub.test", "https://hub.test"]);
      assert.equal(requests.filter((request) => request.method === "GET").length, reads);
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
