import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";
import { makeCliproxyApi } from "./cliproxyApi.ts";

export function runCliproxyApiForkSuite({
  accounts,
  config,
  fixture,
}: {
  accounts: readonly { id: string; auth_index: string; provider: string }[];
  config: Parameters<Effect.Success<typeof makeCliproxyApi>["readAccounts"]>[0];
  fixture: (options: {
    accounts: { id: string; auth_index: string; provider: string }[];
    upstream: (request: { url?: string | undefined }) => { status: number; body: unknown };
  }) => { api: Effect.Effect<Effect.Success<typeof makeCliproxyApi>> };
}) {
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
}
