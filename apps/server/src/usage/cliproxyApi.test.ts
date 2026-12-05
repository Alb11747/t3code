import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientError, HttpClientResponse } from "effect/http";

import { makeCliproxyApi, modelAliasMap } from "./cliproxyApi.ts";

const config = {
  kind: "cliproxy",
  url: "http://hub.test:8317",
  managementKey: "management-secret",
  enabled: true,
} as const;
const accounts = [
  {
    id: "first.json",
    auth_index: "a",
    provider: "codex",
    email: "first@example.com",
    id_token: { chatgpt_account_id: "account-a" },
  },
  {
    id: "second.json",
    auth_index: "b",
    provider: "codex",
    email: "second@example.com",
    id_token: { chatgpt_account_id: "account-b" },
  },
];
const credit = (id: string, expires_at = "2099-01-01T00:00:00Z") => ({
  id,
  expires_at,
  status: "available",
  reset_type: "codex_rate_limits",
});
const RequestBody = Schema.Struct({
  auth_index: Schema.String,
  method: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
  header: Schema.optional(Schema.Record(Schema.String, Schema.String)),
  data: Schema.optional(Schema.String),
});
type RequestBody = typeof RequestBody.Type;
const decodeRequest = Schema.decodeUnknownSync(Schema.fromJsonString(RequestBody));
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

function fixture(
  options: {
    accounts?: Array<{
      id: string;
      auth_index: string;
      provider: string;
      email?: string;
      disabled?: boolean;
      project_id?: string;
      quota_router_subscription_ends_at?: unknown;
      id_token?: { chatgpt_account_id: string; plan_type?: string; chatgpt_plan_type?: string };
    }>;
    upstream?: (request: RequestBody) => { status: number; body: unknown };
    cooldownStatus?: number;
    models?: (name: string) => Response;
  } = {},
) {
  const requests: Array<{ path: string; body?: RequestBody }> = [];
  const http = HttpClient.make((request) =>
    Effect.sync(() => {
      expect(request.headers.authorization).toBe("Bearer management-secret");
      const path = new URL(request.url).pathname;
      const body =
        request.body._tag === "Uint8Array"
          ? decodeRequest(new TextDecoder().decode(request.body.body))
          : undefined;
      requests.push({ path, ...(body ? { body } : {}) });
      if (path.endsWith("/auth-files/models"))
        return HttpClientResponse.fromWeb(
          request,
          options.models?.(new URL(request.url).searchParams.get("name")!) ??
            Response.json({}, { status: 404 }),
        );
      if (path.endsWith("/auth-files"))
        return HttpClientResponse.fromWeb(
          request,
          Response.json({ files: options.accounts ?? accounts }),
        );
      if (path.endsWith("/reset-quota"))
        return HttpClientResponse.fromWeb(
          request,
          Response.json({}, { status: options.cooldownStatus ?? 200 }),
        );
      expect(path).toMatch(/\/v0\/management\/api-call$/);
      expect(body?.header?.Authorization).toBe("Bearer $TOKEN$");
      const upstream = options.upstream?.(body!) ?? {
        status: 200,
        body: body?.url?.endsWith("/consume")
          ? { code: "reset" }
          : body?.url?.endsWith("/rate-limit-reset-credits")
            ? {
                credits: [
                  credit("later", "2099-02-01T00:00:00Z"),
                  credit("first"),
                  credit("expired", "2000-01-01T00:00:00Z"),
                  { ...credit("used"), status: "redeemed" },
                ],
              }
            : {
                plan_type: "pro",
                rate_limit: {
                  secondary_window: {
                    used_percent: 78,
                    reset_at: 4070908800,
                    limit_window_seconds: 604800,
                  },
                },
                credits: { has_credits: true, unlimited: false, balance: "36120.76" },
              },
      };
      return HttpClientResponse.fromWeb(
        request,
        Response.json({ status_code: upstream.status, body: encodeJson(upstream.body) }),
      );
    }),
  );
  return {
    requests,
    api: makeCliproxyApi.pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(NodeCrypto.layer),
    ),
  };
}

const unreachableHub = (
  fail: (
    request: Parameters<Parameters<typeof HttpClient.make>[0]>[0],
  ) => HttpClientError.HttpClientError,
) =>
  makeCliproxyApi.pipe(
    Effect.provideService(
      HttpClient.HttpClient,
      HttpClient.make((request) => Effect.fail(fail(request))),
    ),
    Effect.provide(NodeCrypto.layer),
  );

describe("CLIProxyAPI hub failures", () => {
  it.effect("names the TLS code when the hub's certificate is not trusted", () =>
    Effect.gen(function* () {
      const api = yield* unreachableHub(
        (request) =>
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({
              request,
              // Node's fetch wraps the TLS error, which carries the code, in a generic TypeError.
              cause: new TypeError("fetch failed", {
                cause: Object.assign(new Error("unable to get local issuer certificate"), {
                  code: "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
                }),
              }),
            }),
          }),
      );
      const error = yield* Effect.flip(api.readAccounts(config));
      expect(error.detail).toContain("UNABLE_TO_GET_ISSUER_CERT_LOCALLY");
      expect(error.detail).toContain("NODE_EXTRA_CA_CERTS");
    }),
  );

  // regression: #18168 Limits hub failures name their TLS, HTTP, or timeout cause
  it.effect("ignores a transport code that is not a short Node error code", () =>
    Effect.gen(function* () {
      const api = yield* unreachableHub(
        (request) =>
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({
              request,
              cause: Object.assign(new Error("odd"), { code: "X".repeat(200) }),
            }),
          }),
      );
      const error = yield* Effect.flip(api.readAccounts(config));
      expect(error.detail).toBe("The hub management request failed.");
    }),
  );

  it.effect("names the status, not the body, when the hub rejects the request", () =>
    Effect.gen(function* () {
      const test = HttpClient.make((request) =>
        Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            Response.json({ error: "management-secret is wrong" }, { status: 401 }),
          ),
        ),
      );
      const api = yield* makeCliproxyApi.pipe(
        Effect.provideService(HttpClient.HttpClient, test),
        Effect.provide(NodeCrypto.layer),
      );
      const error = yield* Effect.flip(api.readAccounts(config));
      expect(error.detail).toContain("401");
      expect(error.detail).not.toContain("management-secret");
    }),
  );
});

describe("CLIProxyAPI built-in management API", () => {
  it.effect.each([
    { type: "rate_limit_reached", expected: true },
    { type: "workspace_owner_credits_depleted", expected: undefined },
  ])("preserves Codex quota readings with a $type wire object", ({ type, expected }) =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [accounts[0]!],
        upstream: (request) => ({
          status: 200,
          body: request.url?.endsWith("/rate-limit-reset-credits")
            ? { credits: [] }
            : {
                plan_type: "plus",
                rate_limit_reached_type: { type },
                rate_limit: {
                  secondary_window: {
                    used_percent: 100,
                    reset_at: 4_070_908_800,
                    limit_window_seconds: 604_800,
                  },
                },
                credits: { has_credits: true, unlimited: false, balance: "20" },
              },
        }),
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts(config);
      expect(result[0]?.usageLimits).toMatchObject({
        planType: "plus",
        windows: [{ kind: "weekly", usedPercent: 100 }],
        usageCredits: { balance: 20 },
      });
      expect(result[0]?.usageLimits.rateLimitReached).toBe(expected);
    }),
  );

  it.effect(
    "reads both accounts and their earliest unexpired credits without plugin endpoints",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(1788710400000);
        const test = fixture({
          accounts: accounts.map((account) => ({
            ...account,
            quota_router_subscription_ends_at: "2098-12-30T19:00:00-05:00",
          })),
        });
        const api = yield* test.api;
        const { accounts: result } = yield* api.readAccounts(config);
        expect(result.map((account) => account.usageLimits.resetCredits)).toEqual([
          { availableCount: 2, nextCreditId: "first", nextExpiresAt: "2099-01-01T00:00:00.000Z" },
          { availableCount: 2, nextCreditId: "first", nextExpiresAt: "2099-01-01T00:00:00.000Z" },
        ]);
        expect(result[0]?.usageLimits.windows).toMatchObject([
          { id: "secondary", usedPercent: 78, kind: "weekly" },
        ]);
        expect(result[0]?.usageLimits.usageCredits).toEqual({
          hasCredits: true,
          unlimited: false,
          balance: 36120.76,
        });
        expect(result.map((account) => account.subscriptionEndsAt)).toEqual([
          "2098-12-31T00:00:00.000Z",
          "2098-12-31T00:00:00.000Z",
        ]);
        const calls = test.requests.filter((request) => request.body?.url);
        expect(calls.map((request) => request.body?.auth_index).sort()).toEqual([
          "a",
          "a",
          "b",
          "b",
        ]);
        expect(
          calls.find((request) => request.body?.auth_index === "b")?.body?.header?.[
            "Chatgpt-Account-Id"
          ],
        ).toBe("account-b");
      }),
  );

  it.effect("names the models the hub routes to each account, when the hub lists them", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [...accounts, { ...accounts[1]!, id: "third.json", auth_index: "c" }],
        models: (name) =>
          name === "first.json"
            ? Response.json({ models: [{ id: "gpt-5.6-sol" }, { id: " " }] })
            : name === "third.json"
              ? Response.json({ models: [] })
              : Response.json({}, { status: 404 }),
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts(config);
      expect(result.map((account) => account.models)).toEqual([["gpt-5.6-sol"], undefined, []]);
      expect(result[1]?.usageLimits.windows).toHaveLength(1);
    }),
  );

  it.effect("resolves a missing usage plan from current, then legacy, token plans", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [
          { ...accounts[0]!, id_token: { chatgpt_account_id: "account-a", plan_type: "free" } },
          {
            ...accounts[1]!,
            id_token: {
              chatgpt_account_id: "account-b",
              plan_type: "go",
              chatgpt_plan_type: "plus",
            },
          },
          {
            ...accounts[1]!,
            id: "third.json",
            auth_index: "c",
            id_token: { chatgpt_account_id: "account-c", chatgpt_plan_type: "free" },
          },
        ],
        upstream: (request) => ({
          status: 200,
          body: {
            ...(request.auth_index === "a" ? { plan_type: "plus" } : {}),
            rate_limit: { primary_window: { used_percent: 12 } },
          },
        }),
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts(config);
      expect(result.map((account) => [account.plan, account.usageLimits.windows[0]?.kind])).toEqual(
        [
          ["ChatGPT Plus Subscription", "session"],
          ["ChatGPT Go Subscription", "monthly"],
          ["ChatGPT Free Subscription", "monthly"],
        ],
      );
    }),
  );

  it.effect.each([
    "https://tools.test/cliproxy",
    "https://tools.test/cliproxy/",
    "https://tools.test/cliproxy/management.html",
    "https://tools.test/cliproxy/management.html/",
    "https://tools.test/cliproxy/MANAGEMENT.HTML",
    "https://tools.test/cliproxy/management.html?tab=accounts",
    "https://tools.test/cliproxy/management.html#accounts",
    "https://tools.test/cliproxy/management.html/?tab=accounts",
    "https://tools.test/cliproxy/management.html/#accounts",
  ])("keeps the path of a hub served under a prefix: %s", (url) =>
    Effect.gen(function* () {
      const test = fixture();
      const api = yield* test.api;
      yield* api.readAccounts({ ...config, url });
      expect(test.requests.length).toBeGreaterThan(0);
      expect(
        test.requests.every((request) => request.path.startsWith("/cliproxy/v0/management/")),
      ).toBe(true);
    }),
  );

  it.effect("preserves a hub path that only ends with the panel filename", () =>
    Effect.gen(function* () {
      const test = fixture();
      const api = yield* test.api;
      yield* api.readAccounts({ ...config, url: "https://tools.test/team-management.html" });
      expect(test.requests.length).toBeGreaterThan(0);
      expect(
        test.requests.every((request) =>
          request.path.startsWith("/team-management.html/v0/management/"),
        ),
      ).toBe(true);
    }),
  );

  it.effect("keeps usage when the credits endpoint fails", () =>
    Effect.gen(function* () {
      const test = fixture({
        upstream: (request) =>
          request.url?.endsWith("rate-limit-reset-credits")
            ? { status: 503, body: { token: "do-not-publish" } }
            : { status: 200, body: { rate_limit: { primary_window: { used_percent: 12 } } } },
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts(config);
      expect(result[0]?.usageLimits.windows[0]?.usedPercent).toBe(12);
      expect(result[0]?.usageLimits.resetCredits).toBeUndefined();
    }),
  );

  it.effect("isolates a failed account and never publishes upstream error bodies", () =>
    Effect.gen(function* () {
      const test = fixture({
        upstream: (request) =>
          request.auth_index === "a"
            ? { status: 401, body: { token: "do-not-publish" } }
            : {
                status: 200,
                body: request.url?.endsWith("rate-limit-reset-credits")
                  ? { credits: [] }
                  : { rate_limit: { primary_window: { used_percent: 12 } } },
              },
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts(config);
      expect(result[0]?.usageLimits.unavailable).toEqual({
        reason: "probeFailed",
        message: "The provider refused the hub request (HTTP 401).",
      });
      expect(result[1]?.usageLimits.windows[0]?.usedPercent).toBe(12);
      expect(encodeJson(result)).not.toContain("do-not-publish");
    }),
  );

  it.effect.each([
    { endsAt: "2099-02-01T12:00:00+02:00", expected: "2099-02-01T10:00:00.000Z" },
    { endsAt: "2000-01-01T00:00:00Z", expected: "2000-01-01T00:00:00.000Z" },
    { endsAt: undefined, expected: undefined },
    {
      endsAt: null,
      expected: undefined,
      displayName: "Ultra",
      sessionOnly: true,
      tier: "default_claude_max_20x",
      plan: "Claude Ultra",
    },
    {
      endsAt: undefined,
      expected: undefined,
      tier: "default_claude_max_20x",
      plan: "Claude Ultra",
    },
    { endsAt: "invalid", expected: undefined },
    { endsAt: 123, expected: undefined },
  ])(
    "maps Claude scoped windows and subscription end $endsAt",
    ({ endsAt, expected, displayName, tier, plan, sessionOnly }) =>
      Effect.gen(function* () {
        const test = fixture({
          accounts: [
            { ...accounts[0]!, provider: "claude", quota_router_subscription_ends_at: endsAt },
          ],
          // The usage endpoint answers 429 to requests without a Claude Code user agent.
          upstream: (request) => ({
            status: request.header?.["User-Agent"]?.startsWith("claude-code/") ? 200 : 429,
            body: request.url?.endsWith("/oauth/profile")
              ? {
                  organization: {
                    organization_type: "claude_max",
                    plan_display_name: displayName,
                    rate_limit_tier: tier ?? "default_claude_max_5x",
                  },
                }
              : sessionOnly
                ? { five_hour: { utilization: 10, resets_at: "2099-01-01T00:00:00Z" } }
                : {
                    five_hour: { utilization: 10, resets_at: null },
                    seven_day: { utilization: 50, resets_at: "2099-01-01T00:00:00Z" },
                    limits: [
                      {
                        kind: "weekly_scoped",
                        percent: 80,
                        resets_at: null,
                        scope: { model: { display_name: "Fable" } },
                      },
                    ],
                  },
          }),
        });
        const api = yield* test.api;
        const { accounts: first } = yield* api.readAccounts(config);
        // The plan is read beside the quota reading, so the next reading names it.
        expect(first[0]?.plan).toBe("Claude Subscription");
        yield* api.planReadsSettled;
        const { accounts: result } = yield* api.readAccounts(config);
        expect(result[0]?.plan).toBe(plan ?? "Claude Max 5x");
        expect(result[0]?.subscriptionEndsAt).toBe(expected);
        if (expected === undefined) expect(result[0]).not.toHaveProperty("subscriptionEndsAt");
        expect(
          result[0]?.usageLimits.windows.map((window) => [window.id, window.usedPercent]),
        ).toEqual(
          sessionOnly
            ? [["five_hour", 10]]
            : [
                ["five_hour", 10],
                ["seven_day", 50],
                ["seven_day_fable", 80],
              ],
        );
        expect(result[0]?.usageLimits.unavailable).toBeUndefined();
      }),
  );

  it.effect("keeps the plan observation time across a failed profile and quota poll", () =>
    Effect.gen(function* () {
      const observed = "2026-12-02T00:00:00.000Z";
      yield* TestClock.setTime(Date.parse(observed));
      let unavailable = false;
      const test = fixture({
        accounts: [{ ...accounts[0]!, provider: "claude" }],
        upstream: (request) =>
          unavailable
            ? { status: 503, body: {} }
            : {
                status: 200,
                body: request.url?.endsWith("/oauth/profile")
                  ? { organization: { organization_type: "claude_pro" } }
                  : { five_hour: { utilization: 10 } },
              },
      });
      const api = yield* test.api;
      yield* api.readAccounts(config);
      yield* api.planReadsSettled;

      unavailable = true;
      const quotaTime = "2026-12-02T07:00:00.000Z";
      yield* TestClock.setTime(Date.parse(quotaTime));
      yield* api.readAccounts(config);
      yield* api.planReadsSettled;

      const { accounts: result } = yield* api.readAccounts(config);
      expect(result[0]).toMatchObject({
        plan: "Claude Pro",
        planObservedAt: observed,
        usageLimits: { checkedAt: quotaTime, unavailable: { reason: "probeFailed" } },
      });
    }),
  );

  it.effect.each([
    {
      name: "spend budget",
      budget: {
        spend: {
          enabled: true,
          used: { amount_minor: 4_631, currency: "USD", exponent: 2 },
          limit: { amount_minor: 50_000, currency: "USD", exponent: 2 },
        },
      },
    },
    {
      name: "extra usage",
      budget: {
        extra_usage: {
          is_enabled: true,
          used_credits: 4_631,
          monthly_limit: 50_000,
          utilization: 9,
        },
      },
    },
  ])("keeps Claude monthly spend from $name beside rolling windows", ({ budget }) =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [{ ...accounts[0]!, provider: "claude" }],
        upstream: () => ({
          status: 200,
          body: { five_hour: { utilization: 10, resets_at: null }, ...budget },
        }),
      });
      const { accounts: result } = yield* (yield* test.api).readAccounts(config);
      expect(
        result[0]?.usageLimits.windows.map((window) => [window.id, window.usedPercent]),
      ).toEqual([
        ["five_hour", 10],
        ["monthly_spend", expect.closeTo(9.262, 10)],
      ]);
    }),
  );

  it.effect("omits disabled Claude budgets without losing rolling windows", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [{ ...accounts[0]!, provider: "claude" }],
        upstream: () => ({
          status: 200,
          body: {
            five_hour: { utilization: 10, resets_at: null },
            spend: { enabled: false, used: null, limit: null },
            extra_usage: {
              is_enabled: false,
              used_credits: null,
              monthly_limit: null,
              utilization: null,
            },
          },
        }),
      });
      const { accounts: result } = yield* (yield* test.api).readAccounts(config);
      expect(result[0]?.usageLimits.windows.map((window) => window.id)).toEqual(["five_hour"]);
    }),
  );

  it.effect("keeps a Claude account whose window reports no utilization", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [{ ...accounts[0]!, provider: "claude" }],
        upstream: () => ({
          status: 200,
          body: {
            five_hour: { utilization: null, resets_at: null },
            seven_day: { utilization: 50, resets_at: "2099-01-01T00:00:00Z" },
          },
        }),
      });
      const { accounts: result } = yield* (yield* test.api).readAccounts(config);
      expect(result[0]?.usageLimits.unavailable).toBeUndefined();
      expect(
        result[0]?.usageLimits.windows.map((window) => [window.id, window.usedPercent]),
      ).toEqual([["seven_day", 50]]);
    }),
  );

  it.effect("reads an xAI account as Grok with Grok CLI headers", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [{ id: "xai.json", auth_index: "x", provider: "xai", email: "x@example.com" }],
        upstream: () => ({
          status: 200,
          body: {
            config: {
              creditUsagePercent: 40,
              currentPeriod: { type: "USAGE_PERIOD_TYPE_WEEKLY", end: "2099-01-01T00:00:00Z" },
            },
          },
        }),
      });
      const {
        accounts: [account],
      } = yield* (yield* test.api).readAccounts(config);
      expect(account).toMatchObject({ driver: "grok", email: "x@example.com" });
      expect(account?.usageLimits.windows).toMatchObject([
        { id: "subscription", kind: "weekly", usedPercent: 40 },
      ]);
      const call = test.requests.find((request) => request.body?.url)?.body;
      expect(call?.method).toBe("GET");
      expect(call?.url).toBe("https://cli-chat-proxy.grok.com/v1/billing?format=credits");
      expect(call?.header).toMatchObject({
        "x-xai-token-auth": "xai-grok-cli",
        "x-grok-client-version": expect.any(String),
        "User-Agent": expect.stringMatching(/^grok-cli\//),
      });
    }),
  );

  it.effect.each([
    { name: "a refused xAI call", provider: "xai", status: 403, body: { error: "denied" } },
    { name: "a malformed xAI answer", provider: "xai", status: 200, body: { config: "x" } },
  ])("reports $name as unreadable", ({ provider, status, body }) =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [{ id: `${provider}.json`, auth_index: "a", provider }],
        upstream: () => ({ status, body }),
      });
      const {
        accounts: [account],
      } = yield* (yield* test.api).readAccounts(config);
      expect(account?.usageLimits.unavailable?.reason).toBe("probeFailed");
    }),
  );

  it.effect("skips accounts of providers the hub table does not know", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [
          { id: "kiro.json", auth_index: "k", provider: "kiro", email: "k@example.com" },
          // Antigravity only allows ACP clients, so its internal quota API is never called.
          { id: "antigravity.json", auth_index: "g", provider: "antigravity", project_id: "p" },
          { ...accounts[0]!, provider: "claude" },
        ],
        upstream: () => ({ status: 200, body: { five_hour: { utilization: 1, resets_at: null } } }),
      });
      const { accounts: result } = yield* (yield* test.api).readAccounts(config);
      expect(result.map((account) => account.driver)).toEqual(["claudeAgent"]);
      expect(test.requests.map((request) => request.body?.auth_index)).not.toContain("k");
      expect(test.requests.map((request) => request.body?.auth_index)).not.toContain("g");
    }),
  );

  it.effect("pins redemption to the displayed credit and clears only that account's cooldown", () =>
    Effect.gen(function* () {
      const test = fixture();
      const api = yield* test.api;
      expect(yield* api.consume(config, "second.json", "credit-b")).toEqual({ outcome: "reset" });
      expect(yield* api.consume(config, "second.json", "credit-b")).toEqual({ outcome: "reset" });
      const redemptions = test.requests.filter((request) =>
        request.body?.url?.endsWith("/consume"),
      );
      expect(redemptions).toHaveLength(2);
      expect(redemptions[0]?.body?.data).toBe(redemptions[1]?.body?.data);
      expect(redemptions[0]?.body?.data).toBe(
        encodeJson({
          redeem_request_id: "519d5243-011a-5b7b-91f3-44d85f095705",
          credit_id: "credit-b",
        }),
      );
      expect(
        test.requests
          .filter((request) => request.path.endsWith("/reset-quota"))
          .map((request) => request.body?.auth_index),
      ).toEqual(["b", "b"]);
    }),
  );

  it.effect("reports redemption success even if cooldown clearing fails", () =>
    Effect.gen(function* () {
      const api = yield* fixture({ cooldownStatus: 404 }).api;
      const result = yield* api.consume(config, "first.json", "credit");
      expect(result.outcome).toBe("reset");
      expect(result.warning).toContain("cooldown");
    }),
  );

  it.effect("skips disabled accounts and rejects redemption on them", () =>
    Effect.gen(function* () {
      const test = fixture({ accounts: [{ ...accounts[0]!, disabled: true }] });
      const api = yield* test.api;
      expect(yield* api.readAccounts(config)).toEqual({ accounts: [], unreadProviders: [] });
      expect((yield* api.consume(config, "first.json", "credit").pipe(Effect.result))._tag).toBe(
        "Failure",
      );
      expect(test.requests.every((request) => request.path.endsWith("/auth-files"))).toBe(true);
    }),
  );

  it.effect("names the providers of enabled accounts it cannot read", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [
          { id: "kimi.json", auth_index: "k", provider: "kimi-ai" },
          { id: "gemini.json", auth_index: "g", provider: "antigravity" },
          { id: "other.json", auth_index: "o", provider: "kimi-ai" },
          { id: "off.json", auth_index: "x", provider: "qwen", disabled: true },
        ],
      });
      const api = yield* test.api;
      expect(yield* api.readAccounts(config)).toEqual({
        accounts: [],
        unreadProviders: ["antigravity", "kimi-ai"],
      });
      expect(test.requests.every((request) => request.path.endsWith("/auth-files"))).toBe(true);
    }),
  );

  it.effect("keeps the same redemption id after an uncertain upstream failure", () =>
    Effect.gen(function* () {
      let attempts = 0;
      const test = fixture({
        upstream: () =>
          ++attempts === 1
            ? { status: 503, body: {} }
            : { status: 200, body: { code: "already_redeemed" } },
      });
      const api = yield* test.api;
      expect((yield* api.consume(config, "first.json", "credit").pipe(Effect.result))._tag).toBe(
        "Failure",
      );
      expect(yield* api.consume(config, "first.json", "credit")).toEqual({
        outcome: "alreadyRedeemed",
      });
      const data = test.requests
        .filter((request) => request.body?.url?.endsWith("/consume"))
        .map((request) => request.body?.data);
      expect(data[0]).toBe(data[1]);
      expect(test.requests.filter((request) => request.path.endsWith("/reset-quota"))).toHaveLength(
        1,
      );
    }),
  );

  it.effect("rejects unknown accounts without forwarding a redemption", () =>
    Effect.gen(function* () {
      const test = fixture();
      const api = yield* test.api;
      const result = yield* api.consume(config, "missing.json", "credit").pipe(Effect.result);
      expect(result._tag).toBe("Failure");
      expect(test.requests).toHaveLength(1);
    }),
  );
});

describe("quota-router next-pick preview", () => {
  const hubAnswering = (answer: (url: URL) => Response) =>
    makeCliproxyApi.pipe(
      Effect.provideService(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.succeed(HttpClientResponse.fromWeb(request, answer(new URL(request.url)))),
        ),
      ),
      Effect.provide(NodeCrypto.layer),
    );

  it.effect("asks for the session's pick and returns that account's reset", () =>
    Effect.gen(function* () {
      const seen: URL[] = [];
      const api = yield* hubAnswering((url) => {
        seen.push(url);
        return Response.json({
          account: "account-0123456789abcdef",
          basis: "pinned",
          reset_at: "2026-11-12T17:30:00.123456789+01:00",
        });
      });
      const pick = yield* api.nextPickReset(config, {
        provider: "claude",
        session: "abc def",
        model: "claude-opus-5-5",
      });
      expect(pick).toEqual({
        resetsAt: "2026-11-12T16:30:00.123Z",
        lastAccount: "account-0123456789abcdef",
      });
      expect(seen[0]?.pathname).toMatch(/\/v0\/management\/control\/next$/);
      expect(Object.fromEntries(seen[0]!.searchParams)).toEqual({
        provider: "claude",
        session: "abc def",
        model: "claude-opus-5-5",
      });
    }),
  );

  it.effect("keeps the account preview when a router sends an unfamiliar Codex quota shape", () =>
    Effect.gen(function* () {
      const api = yield* hubAnswering(() =>
        Response.json({
          account: "fixture-account",
          basis: "pinned",
          codex_quota: { state: "new-state", version: 2 },
        }),
      );
      expect(yield* api.nextPick(config, { provider: "codex" })).toMatchObject({
        account: "fixture-account",
        basis: "pinned",
      });
    }),
  );

  it.effect("falls back when the router cannot determine an account", () =>
    Effect.gen(function* () {
      const api = yield* hubAnswering(() =>
        Response.json({ provider: "codex", account: null, basis: "earliest", reset_at: null }),
      );
      expect(yield* api.nextPickReset(config, { provider: "codex" })).toBeNull();
    }),
  );

  it.effect("reports that a stock hub without the route cannot preview picks", () =>
    Effect.gen(function* () {
      const api = yield* hubAnswering(() => new Response("404 page not found", { status: 404 }));
      expect(yield* api.nextPickReset(config, { provider: "codex" })).toBeNull();
    }),
  );
});

describe("hub model aliases", () => {
  it("maps each channel's retired IDs to the model that answers them", () => {
    expect(
      modelAliasMap({
        "oauth-model-alias": {
          Claude: [
            { name: "claude-opus-5-5", alias: "claude-opus-4-7" },
            // The proxy keeps the first target for an ID and skips self-aliases.
            { name: "claude-sonnet-5-5", alias: "claude-opus-4-7" },
            { name: "claude-fable-5-2", alias: "claude-fable-5-2" },
          ],
          codex: [{ name: "gpt-6.1-sol", alias: "gpt-6-sol" }],
          gemini: null,
        },
      }),
    ).toEqual({
      claude: { "claude-opus-4-7": "claude-opus-5-5" },
      codex: { "gpt-6-sol": "gpt-6.1-sol" },
    });
    expect(modelAliasMap({ "oauth-model-alias": null })).toEqual({});
  });
});
