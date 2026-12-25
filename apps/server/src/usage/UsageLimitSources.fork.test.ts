import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { ServerConfigStreamEvent } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as HostPowerMonitor from "../background/HostPowerMonitor.ts";
import * as Schema from "effect/Schema";
import * as Logger from "effect/Logger";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";
import { usageSourceRefreshDelay } from "./usageSourceRetry.fork.ts";

it("backs off from 30 seconds to 4 minutes, then returns to the idle interval", () => {
  const idle = 15 * 60_000;
  expect(
    [0, 1, 2, 3, 4, 5, 6, 7, 40].map((failed) => usageSourceRefreshDelay(failed, idle)),
  ).toEqual([idle, 30_000, 60_000, 120_000, 240_000, 240_000, 240_000, idle, idle]);
});

it.effect("re-reads a hub that failed sooner than the idle interval, then returns to it", () => {
  let accountReads = 0;
  // 2026-12-11 19:10-19:26Z: an ~8-minute router blip stayed "unavailable" until the next
  // 15-minute idle read, refusing account-named launches meanwhile.
  let hubUp = false;
  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.streamChanges.pipe(
      Stream.filter((next) => next.length > 0),
      Stream.runHead,
    );
    const error = Effect.map(sources.current, (current) => current[0]?.error);
    expect(accountReads).toBe(1);
    expect(yield* error).toBeDefined();
    // Retries at 30 s, then 60 s after that, with the hub still down.
    yield* TestClock.adjust("29 seconds");
    expect(accountReads).toBe(1);
    yield* TestClock.adjust("1 second");
    expect(accountReads).toBe(2);
    yield* TestClock.adjust("59 seconds");
    expect(accountReads).toBe(2);
    yield* TestClock.adjust("1 second");
    expect(accountReads).toBe(3);
    // The hub recovers; the next retry, 120 s later, clears the error.
    hubUp = true;
    yield* TestClock.adjust("119 seconds");
    expect(accountReads).toBe(3);
    yield* TestClock.adjust("1 second");
    expect(accountReads).toBe(4);
    expect(yield* error).toBeUndefined();
    // A good read resets the backoff to the 15-minute idle interval.
    yield* TestClock.adjust("14 minutes");
    expect(accountReads).toBe(4);
    yield* TestClock.adjust("1 minute");
    expect(accountReads).toBe(5);
  }).pipe(
    Effect.provide(
      hubLayers(["hub"], () => {
        accountReads += 1;
        return hubUp;
      }),
    ),
    Effect.scoped,
  );
});

it.effect("a hub that never reads does not slow the retries of another hub", () => {
  const reads = { broken: 0, good: 0 };
  let goodUp = true;
  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.streamChanges.pipe(
      Stream.filter((next) => next.length > 0),
      Stream.runHead,
    );
    // The broken hub spends its fast retries (30 s, 1, 2, 4, 4 and 4 minutes), then waits the
    // 15-minute idle interval.
    // The clock moves in steps so each read schedules the next from its own time.
    const advance = (seconds: number) =>
      Effect.repeat(TestClock.adjust("30 seconds"), { times: seconds / 30 - 1 });
    yield* advance(930);
    expect(reads).toEqual({ broken: 7, good: 7 });
    goodUp = false;
    yield* advance(900);
    expect(reads).toEqual({ broken: 8, good: 8 });
    // The good hub's first failure retries 30 s later, though the broken hub still fails.
    yield* TestClock.adjust("29 seconds");
    expect(reads.good).toBe(8);
    yield* TestClock.adjust("1 second");
    expect(reads.good).toBe(9);
  }).pipe(
    Effect.provide(
      hubLayers(["broken", "good"], (hub) => {
        reads[hub as keyof typeof reads] += 1;
        return hub === "good" && goodUp;
      }),
    ),
    Effect.scoped,
  );
});

/** Enabled CLIProxy hubs at https://<id>.test; `read` counts an account read and says if it works. */
const encodeJSON = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const idlePolicy = BackgroundPolicy.layer.pipe(
  Layer.provide(ServerSettings.layerTest()),
  Layer.provide(Layer.effect(HostPowerMonitor.HostPowerMonitor, HostPowerMonitor.make())),
);
const hubLayers = (ids: ReadonlyArray<string>, read: (id: string) => boolean) =>
  Layer.mergeAll(
    ServerSettings.layerTest({
      backgroundActivity: {
        profile: "custom",
        overrides: { providerHealthRefreshInterval: Duration.hours(6) },
      },
      usageLimitSources: Object.fromEntries(
        ids.map((id) => [
          UsageLimitSourceId.make(id),
          {
            kind: "cliproxy" as const,
            url: `https://${id}.test`,
            managementKey: "key",
            enabled: true,
          },
        ]),
      ),
    }),
    idlePolicy,
    Layer.succeed(SecretResolver.SecretResolver, {
      label: (provider) => Effect.succeed(provider),
      read: (references) => Effect.succeed(references.map(() => undefined)),
      invalidate: () => Effect.void,
    }),
    Layer.succeed(
      HttpClient.HttpClient,
      HttpClient.make((request) =>
        Effect.sync(() => {
          const url = new URL(request.url);
          if (url.pathname.endsWith("/auth-files") && read(url.hostname.replace(/\.test$/, ""))) {
            return HttpClientResponse.fromWeb(
              request,
              Response.json({ files: [{ id: "a.json", auth_index: "a", provider: "codex" }] }),
            );
          }
          return HttpClientResponse.fromWeb(request, new Response("down", { status: 503 }));
        }),
      ),
    ),
    NodeCrypto.layer,
  );
const encodeConfigEvent = Schema.encodeSync(ServerConfigStreamEvent);
const decodeConfigEvent = Schema.decodeEffect(ServerConfigStreamEvent);

it.effect("publishes a Codex credit policy through the server config subscription codec", () => {
  const alias = "account-0123456789abcdef";
  const sourceId = UsageLimitSourceId.make("offline-router");
  const malformedSourceId = UsageLimitSourceId.make("malformed-router");
  const warnings: string[] = [];
  const logger = Logger.make(({ logLevel, message }) => {
    if (logLevel === "Warn") warnings.push(String(message));
  });
  const policy = {
    enabled: true,
    revision: "0",
    primed_resets: [
      {
        account: alias,
        claims_remaining: 2,
        expires_at: "2026-12-09T07:59:59Z",
        source: "fixture",
      },
    ],
    expected_resets: [
      {
        account: alias,
        window: "7d" as const,
        expected_at: "2026-12-09T07:59:59Z",
        date: "2026-12-08",
        timezone: "America/Los_Angeles",
        source: "Offline fixture",
      },
    ],
  };
  const legacyPolicy = { ...policy, mode: "full", effective_modes: { [alias]: "drain" } };
  const replies: Record<string, unknown> = {
    "auth-files": {
      files: [
        {
          id: "forecast.json",
          auth_index: "forecast-slot",
          provider: "codex",
          email: "forecast@example.test",
        },
      ],
    },
    "auth-files/models": { models: [{ id: "gpt-5.4" }] },
    control: {
      accounts: [{ provider: "codex", auth_index: "forecast-slot", account: alias }],
      codex_credits: legacyPolicy,
    },
    "api-call": {
      status_code: 200,
      body: encodeJSON({
        plan_type: "pro",
        rate_limit: { primary_window: { used_percent: 1, limit_window_seconds: 18000 } },
      }),
    },
    "oauth-model-alias": { "oauth-model-alias": {} },
    "control/quota/t3": { version: 1, accounts: [] },
  };
  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    const snapshots = yield* sources.streamChanges.pipe(
      Stream.filter((sources) => sources.length > 0),
      Stream.runHead,
      Effect.flatMap(Effect.fromOption),
    );
    expect(snapshots[0]?.accounts[0]?.routerAlias).toBe(alias);
    expect(snapshots[0]?.codexCreditPolicy).toEqual(policy);
    expect(snapshots[1]?.accounts[0]?.routerAlias).toBe("forecast@example.test");

    const encoded = encodeConfigEvent({
      version: 1,
      type: "usageLimitSourcesUpdated",
      payload: { sources: snapshots },
    });
    const decoded = yield* decodeConfigEvent(encoded);
    expect(decoded).toMatchObject({
      type: "usageLimitSourcesUpdated",
      payload: {
        sources: [{ id: sourceId, accounts: [{ routerAlias: alias }], codexCreditPolicy: policy }],
      },
    });
    expect(warnings).toEqual([
      expect.stringContaining(`Usage limit source failed snapshot validation,${malformedSourceId}`),
    ]);
  }).pipe(
    Effect.provide([
      ServerSettings.layerTest({
        usageLimitSources: {
          [sourceId]: {
            kind: "cliproxy",
            url: "http://127.0.0.1:18377",
            managementKey: "fixture",
            enabled: true,
          },
          [malformedSourceId]: {
            kind: "cliproxy",
            url: "http://127.0.0.1:18378",
            managementKey: "fixture",
            enabled: true,
          },
        },
      }),
      idlePolicy,
      Layer.succeed(SecretResolver.SecretResolver, {
        label: (provider) => Effect.succeed(provider),
        read: (references) => Effect.succeed(references.map(() => undefined)),
        invalidate: () => Effect.void,
      }),
      Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.sync(() => {
            const url = new URL(request.url);
            const path = url.pathname.replace(/^\/v0\/management\//, "");
            const response =
              url.port === "18378" && path === "control"
                ? {
                    accounts: [
                      {
                        provider: "codex",
                        auth_index: "forecast-slot",
                        account: "forecast@example.test",
                      },
                    ],
                    codex_credits: legacyPolicy,
                  }
                : replies[path];
            return HttpClientResponse.fromWeb(
              request,
              response === undefined
                ? new Response(null, { status: 404 })
                : Response.json(response),
            );
          }),
        ),
      ),
      NodeCrypto.layer,
      Logger.layer([logger]),
    ]),
  );
});

it.effect("publishes validated HTTP quotas and refreshes only accounts that opt in", () => {
  const window = { id: "monthly", kind: "monthly", label: "Monthly", usedPercent: 35 };
  const accounts = [
    { id: "account", label: "External plan", providerInstanceId: "work-codex", windows: [window] },
  ];
  const sourceId = UsageLimitSourceId.make("quota");
  const requests = new Set<string>();
  let usedPercent = 35;
  let oversized = false;
  let refreshable = false;
  let status = 200;
  const retryAt = "2026-11-27T07:35:00Z";
  const client = HttpClient.make((request, url) =>
    Effect.sync(() => {
      requests.add(`${request.method} ${url.href}`);
      expect(url.href).toBe("https://quota.test/v1");
      expect(request.headers.authorization).toBe("Bearer test-token");
      if (request.method === "POST") {
        expect(request.body._tag).toBe("Uint8Array");
        if (request.body._tag === "Uint8Array") {
          expect(JSON.parse(new TextDecoder().decode(request.body.body))).toEqual({
            accountId: "account",
          });
        }
        if (status !== 200)
          return HttpClientResponse.fromWeb(request, new Response(null, { status }));
        usedPercent = 60;
      }
      return HttpClientResponse.fromWeb(
        request,
        new Response(
          new ReadableStream({
            start(controller) {
              controller.enqueue(
                new TextEncoder().encode(
                  encodeJSON({
                    version: 1,
                    accounts: [
                      {
                        ...accounts[0],
                        ...(refreshable
                          ? { refreshable: true, refreshAfter: retryAt, readAt: retryAt }
                          : {}),
                        windows: [{ ...window, usedPercent }],
                      },
                    ],
                  }),
                ),
              );
              if (oversized) controller.enqueue(new Uint8Array(1024 * 1024).fill(32));
              controller.close();
            },
          }),
        ),
      );
    }),
  );
  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.refresh;
    const [snapshot] = yield* sources.current;
    expect(snapshot).toMatchObject({ kind: "http", accounts: [], quotaAccounts: accounts });
    expect(snapshot?.origin).toBeUndefined();
    yield* sources.refreshModelAliases;
    expect([...requests]).toEqual(["GET https://quota.test/v1"]);
    expect(yield* sources.hub(sourceId)).toBeNull();
    const input = { sourceId, accountId: "account" };
    expect((yield* sources.refreshHttpQuota(input).pipe(Effect.result))._tag).toBe("Failure");
    expect([...requests]).toEqual(["GET https://quota.test/v1"]);
    refreshable = true;
    yield* sources.refresh;
    expect(yield* sources.refreshHttpQuota(input)).toEqual({ outcome: "refreshed" });
    expect([...requests]).toEqual(["GET https://quota.test/v1", "POST https://quota.test/v1"]);
    expect((yield* sources.current)[0]?.quotaAccounts?.[0]?.windows[0]?.usedPercent).toBe(60);
    status = 429;
    expect(yield* sources.refreshHttpQuota(input)).toEqual({ outcome: "rate-limited", retryAt });

    // The token may scope the dataset, so this source is never shared across environments.
    expect(snapshot?.endpoint).toBeUndefined();
    usedPercent = 101;
    yield* sources.refresh;
    const [failed] = yield* sources.current;
    expect(failed).toMatchObject({ accounts: [], error: "Could not read the HTTP quota source." });
    expect(failed?.quotaAccounts).toBeUndefined();
    usedPercent = 35;
    oversized = true;
    yield* sources.refresh;
    expect((yield* sources.current)[0]).toMatchObject({
      accounts: [],
      error: "Could not read the HTTP quota source.",
    });
  }).pipe(
    Effect.provide([
      Layer.succeed(SecretResolver.SecretResolver, {
        label: (provider) => Effect.succeed(provider),
        read: (references) => Effect.succeed(references.map(() => undefined)),
        invalidate: () => Effect.void,
      }),
      ServerSettings.layerTest({
        usageLimitSources: {
          [sourceId]: {
            kind: "http",
            url: "https://quota.test/v1",
            managementKey: "test-token",
            enabled: true,
          },
        },
      }),
      idlePolicy,
      Layer.succeed(HttpClient.HttpClient, client),
      NodeCrypto.layer,
    ]),
  );
});

it("ignores a lapsed account when the live ones will refill", () => {
  const checkedAt = "2026-09-03T12:00:00.000Z";
  const resetsAt = "2026-09-03T14:00:00.000Z";
  const driver = ProviderDriverKind.make("claudeAgent");
  const spent = {
    id: "seven_day",
    kind: "weekly",
    label: "Weekly",
    usedPercent: 100,
    resetsAt,
  } as const;
  const accounts = [
    { id: "live", driver, usageLimits: { checkedAt, windows: [spent] } },
    {
      id: "lapsed",
      driver,
      subscriptionLapsed: true,
      usageLimits: { checkedAt, windows: [], unavailable: { reason: "probeFailed" } },
    },
  ] as const;
  const source = {
    id: UsageLimitSourceId.make("hub"),
    kind: "cliproxy",
    label: "Hub",
    checkedAt,
    accounts,
  } as const;
  expect(UsageLimitSources.hubPoolResetAt([source], driver, null, Date.parse(checkedAt))).toBe(
    resetsAt,
  );
});

// Lapsed Claude accounts answer usage reads with 403 and 429 in turn, live ones now and then with 429.
it.effect("marks an ended account lapsed once Anthropic refuses it, until it reads again", () => {
  const end = "2026-09-03T12:10:00.000Z";
  let endsAt: string | undefined = end;
  let hubUp = true;
  let status = 200;
  let plan = "claude_pro";
  const client = HttpClient.make((request) =>
    Effect.sync(() => {
      const path = new URL(request.url).pathname;
      const json = (body: unknown) => HttpClientResponse.fromWeb(request, Response.json(body));
      if (path.endsWith("/auth-files")) {
        return json({
          files: [
            {
              id: "a.json",
              auth_index: "a",
              provider: "claude",
              email: "a@example.com",
              ...(endsAt ? { quota_router_subscription_ends_at: endsAt } : {}),
            },
          ],
        });
      }
      if (
        hubUp &&
        request.body._tag === "Uint8Array" &&
        new TextDecoder().decode(request.body.body).includes("/oauth/profile")
      ) {
        return json({
          status_code: 200,
          body: `{"organization":{"organization_type":"${plan}"}}`,
        });
      }
      return path.endsWith("/api-call") && hubUp
        ? json({
            status_code: status,
            body: status === 200 ? '{"five_hour":{"utilization":10,"resets_at":null}}' : "{}",
          })
        : HttpClientResponse.fromWeb(request, new Response("down", { status: 503 }));
    }),
  );
  const run = Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.firstRefreshDone;
    const readAs = Effect.fnUntraced(function* (next: { status?: number; hubUp?: boolean }) {
      status = next.status ?? 200;
      hubUp = next.hubUp ?? true;
      yield* TestClock.adjust("6 minutes");
      yield* sources.refresh;
      const account = (yield* sources.current)[0]?.accounts[0];
      return account?.subscriptionLapsed ? "lapsed" : account?.usageLimits.windows.length;
    });
    // Before the end, a throttled read keeps the last reading.
    expect(yield* readAs({ status: 429 })).toBe(1);
    // Past the end, only the provider's own refusal counts, and a hub fault does not undo it.
    expect(yield* readAs({ hubUp: false })).toBe(1);
    expect(yield* readAs({ status: 403 })).toBe("lapsed");
    expect(yield* readAs({ hubUp: false })).toBe("lapsed");
    expect(yield* readAs({ status: 429 })).toBe("lapsed");
    // Resubscribed: a good read restores it even while the old end is still declared.
    expect(yield* readAs({ status: 200 })).toBe(1);
    expect(yield* readAs({ status: 403 })).toBe("lapsed");
    // The router clears a renewed account's end, so a throttled read no longer hides it.
    endsAt = undefined;
    expect(yield* readAs({ status: 429 })).toBe(0);
    // A throttled read keeps the last reading but not the plan the account had then.
    expect(yield* readAs({ status: 200 })).toBe(1);
    // The first of these two reads falls an hour after the first plan read and starts the next one.
    plan = "claude_max";
    expect(yield* readAs({ status: 429 })).toBe(1);
    expect(yield* readAs({ status: 429 })).toBe(1);
    expect((yield* sources.current)[0]?.accounts[0]?.plan).toBe("Claude Max");
  });
  const layered = run.pipe(
    Effect.provide(
      Layer.mergeAll(
        ServerSettings.layerTest({
          backgroundActivity: {
            profile: "custom",
            overrides: { providerHealthRefreshInterval: Duration.hours(6) },
          },
          usageLimitSources: {
            [UsageLimitSourceId.make("hub")]: {
              kind: "cliproxy",
              url: "https://hub.test",
              managementKey: "key",
              enabled: true,
            },
          },
        }),
        idlePolicy,
        Layer.succeed(SecretResolver.SecretResolver, {
          label: (provider) => Effect.succeed(provider),
          read: (references) => Effect.succeed(references.map(() => undefined)),
          invalidate: () => Effect.void,
        }),
        Layer.succeed(HttpClient.HttpClient, client),
        NodeCrypto.layer,
      ),
    ),
    Effect.scoped,
  );
  // Set before the layers start their timers, which would otherwise replay every tick since 1970.
  return TestClock.setTime(Date.parse("2026-09-03T12:00:00.000Z")).pipe(Effect.andThen(layered));
});

it.effect("keeps a hub's model aliases when its account read fails", () =>
  Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    const [snapshot] = yield* sources.streamChanges.pipe(
      Stream.filter((next) => next.length > 0),
      Stream.runHead,
      Effect.flatMap(Effect.fromOption),
    );
    expect(snapshot?.error).toBeDefined();
    expect(snapshot?.modelAliases).toEqual({ codex: { "gpt-6-sol": "gpt-6.1-sol" } });
  }).pipe(
    Effect.provide([
      ServerSettings.layerTest({
        usageLimitSources: {
          [UsageLimitSourceId.make("hub")]: {
            kind: "cliproxy",
            url: "https://hub.test",
            managementKey: "key",
            enabled: true,
          },
        },
      }),
      idlePolicy,
      Layer.succeed(SecretResolver.SecretResolver, {
        label: (provider) => Effect.succeed(provider),
        read: (references) => Effect.succeed(references.map(() => undefined)),
        invalidate: () => Effect.void,
      }),
      Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.sync(() =>
            new URL(request.url).pathname.endsWith("oauth-model-alias")
              ? HttpClientResponse.fromWeb(
                  request,
                  Response.json({
                    "oauth-model-alias": { codex: [{ name: "gpt-6.1-sol", alias: "gpt-6-sol" }] },
                  }),
                )
              : HttpClientResponse.fromWeb(request, new Response("down", { status: 503 })),
          ),
        ),
      ),
      NodeCrypto.layer,
    ]),
    Effect.scoped,
  ),
);

it.effect(
  "publishes a router's late aliases with no client watching, but not for pace numbers",
  () => {
    let accountReads = 0;
    let pace = 10;
    // The router has not listed its accounts when the server starts (2026-11-27: account-named
    // launches were refused for hours).
    let routerReady = false;
    const aliasesOf = (snapshots: ReadonlyArray<UsageLimitSourceSnapshot>) =>
      snapshots.flatMap((source) => source.accounts.map((account) => account.routerAlias ?? null));
    return Effect.gen(function* () {
      const sources = yield* UsageLimitSources.make;
      yield* sources.streamChanges.pipe(
        Stream.filter((next) => next.length > 0),
        Stream.runHead,
      );
      expect(accountReads).toBe(1);
      expect(aliasesOf(yield* sources.current)).toEqual([null, null]);
      routerReady = true;
      // No foreground client keeps the background refresh off, and its 6-hour interval does not
      // hold back the refresh of a snapshot 15 minutes old.
      yield* TestClock.adjust("10 minutes");
      expect(accountReads).toBe(1);
      yield* TestClock.adjust("5 minutes");
      expect(accountReads).toBe(2);
      expect(aliasesOf(yield* sources.current)).toEqual(["account-a", "account-b"]);
      // Pace changes on every control read; only a change of account names re-reads them.
      const hub = { url: "https://hub.test", managementKey: "key" };
      for (const next of [20, 30]) {
        pace = next;
        yield* sources.control(UsageLimitSourceId.make("hub"), hub);
        yield* TestClock.adjust("1 second");
      }
      expect(accountReads).toBe(2);
    }).pipe(
      Effect.provide([
        ServerSettings.layerTest({
          backgroundActivity: {
            profile: "custom",
            overrides: { providerHealthRefreshInterval: Duration.hours(6) },
          },
          usageLimitSources: {
            [UsageLimitSourceId.make("hub")]: {
              kind: "cliproxy",
              url: "https://hub.test",
              managementKey: "key",
              enabled: true,
            },
          },
        }),
        idlePolicy,
        Layer.succeed(SecretResolver.SecretResolver, {
          label: (provider) => Effect.succeed(provider),
          read: (references) => Effect.succeed(references.map(() => undefined)),
          invalidate: () => Effect.void,
        }),
        Layer.succeed(
          HttpClient.HttpClient,
          HttpClient.make((request) =>
            Effect.sync(() => {
              const path = new URL(request.url).pathname;
              if (path.endsWith("/control")) {
                return HttpClientResponse.fromWeb(
                  request,
                  Response.json({
                    accounts: routerReady
                      ? ["a", "b"].map((index) => ({
                          account: `account-${index}`,
                          provider: "codex",
                          auth_index: index,
                          pace: { "5h": { used: pace } },
                        }))
                      : null,
                  }),
                );
              }
              if (path.endsWith("/auth-files")) {
                accountReads += 1;
                return HttpClientResponse.fromWeb(
                  request,
                  Response.json({
                    files: ["a", "b"].map((index) => ({
                      id: `${index}.json`,
                      auth_index: index,
                      provider: "codex",
                    })),
                  }),
                );
              }
              return HttpClientResponse.fromWeb(request, new Response("down", { status: 503 }));
            }),
          ),
        ),
        NodeCrypto.layer,
      ]),
      Effect.scoped,
    );
  },
);
