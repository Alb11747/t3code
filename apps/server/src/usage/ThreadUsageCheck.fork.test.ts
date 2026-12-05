import { describe, expect, it } from "@effect/vitest";
import {
  ProviderInstanceId,
  type ServerProvider,
  type ServerProviderUsageWindow,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as Settings from "../serverSettings.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ThreadUsage from "./ThreadUsageCheck.fork.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

const NOW = Date.parse("2026-11-30T03:00:00Z");
const CHECKED = "2026-11-30T03:00:00.000Z";
const RESET = "2026-11-30T05:00:00.000Z";
const window = (id: string, usedPercent: number, resetsAt = RESET): ServerProviderUsageWindow => ({
  id,
  usedPercent,
  resetsAt,
  label: id,
  kind: "weekly",
});

describe("thread usage checks", () => {
  it.effect.each([
    { name: "allows a full weekly bar without credit drain", balance: 20, limited: false },
    {
      name: "native default blocks without a drop",
      useDefault: true,
      initialPercent: 99,
      balance: 20,
      limited: true,
    },
    { name: "holds after credits drain", balance: 19, limited: true },
    {
      name: "holds on five-hour drain while the weekly bar has room",
      session: true,
      balance: 19,
      limited: true,
    },
    {
      name: "releases when five-hour credits stop draining",
      session: true,
      balance: 19,
      rebound: 19,
      limited: true,
    },
    {
      name: "pairs five-hour readings with 30 seconds of reset drift",
      session: true,
      balance: 19,
      reset: "2026-11-30T05:00:30.000Z",
      limited: true,
    },
    {
      name: "does not pair five-hour readings with 90 seconds of reset drift",
      session: true,
      balance: 19,
      reset: "2026-11-30T05:01:30.000Z",
      limited: false,
    },
    {
      name: "allows small weekly reset timestamp drift",
      balance: 19,
      reset: "2026-11-30T05:00:30.000Z",
      limited: true,
    },
    {
      name: "holds when credits drain as the weekly bar reaches 100%",
      initialPercent: 99,
      balance: 19,
      limited: true,
    },
    { name: "releases after credits rebound", balance: 19, rebound: 21, limited: true },
    { name: "releases after credits stop draining", balance: 19, rebound: 19, limited: true },
    { name: "holds on the explicit rate-limit flag", balance: 20, flag: true, limited: true },
    {
      name: "ignores an expired rate-limit flag",
      balance: 20,
      flag: true,
      expire: true,
      reset: "2026-11-30T03:00:30.000Z",
      limited: true,
    },
    {
      name: "honors a 3-minute-old rate-limit flag at 99% in drain mode",
      balance: 20,
      flag: true,
      flagAge: 180_000,
      expire: true,
      percent: 99,
      limited: true,
    },
    {
      name: "honors a 3-minute-old rate-limit flag at 99% in full mode",
      useDefault: true,
      initialPercent: 99,
      balance: 20,
      flag: true,
      flagAge: 180_000,
      expire: true,
      percent: 99,
      limited: true,
    },
    {
      name: "honors a five-hour flag alongside an expired full weekly reading",
      session: true,
      expiredWeekly: true,
      balance: 20,
      flag: true,
      limited: true,
    },
    { name: "does not compare across plans", balance: 19, plan: "pro", limited: false },
    { name: "does not compare across accounts", balance: 19, switched: true, limited: false },
    {
      name: "does not compare across resets",
      balance: 19,
      reset: "2026-12-07T05:00:00Z",
      limited: false,
    },
    { name: "does not compare old credit samples", balance: 19, gap: 180_000, limited: false },
  ])(
    "$name",
    ({
      balance,
      expire,
      expiredWeekly,
      flag,
      flagAge,
      gap = 1_000,
      initialPercent = 100,
      limited,
      percent = 100,
      plan = "plus",
      rebound,
      reset = RESET,
      session,
      switched,
      useDefault,
    }) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const instanceId = ProviderInstanceId.make("codex");
        const modelSelection = { instanceId, model: "gpt-5" };
        const readingWindows = (
          usedPercent: number,
          resetsAt = RESET,
        ): ServerProviderUsageWindow[] =>
          session
            ? [
                {
                  ...window("primary", usedPercent, resetsAt),
                  kind: "session",
                  windowDurationMins: 300,
                },
                expiredWeekly
                  ? window("secondary", 100, CHECKED)
                  : window("secondary", 50, "2026-12-07T05:00:00.000Z"),
              ]
            : [window("secondary", usedPercent, resetsAt)];
        const initial = {
          checkedAt: CHECKED,
          windows: readingWindows(initialPercent),
          planType: "plus",
          usageCredits: { hasCredits: true, unlimited: false, balance: 20 },
        };
        let provider = {
          driver: "codex",
          instanceId,
          auth: { status: "authenticated", type: "oauth", email: "fixture@example.com" },
          usageLimits: initial,
        } as unknown as ServerProvider;
        const layer = ThreadUsage.layer.pipe(
          Layer.provide(Settings.layerTest(useDefault ? {} : { codexExhaustionMode: "drain" })),
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.sync(() => [provider]),
                streamChanges: Stream.never,
              }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({
                current: Effect.succeed([]),
                streamChanges: Stream.never,
              }),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const usage = yield* ThreadUsage.ThreadUsageCheck;
          expect(yield* usage.check({ modelSelection, planUsageOnly: true })).toEqual({
            status: "available",
          });
          yield* TestClock.adjust(gap);
          const next = {
            ...initial,
            checkedAt: DateTime.formatIso(yield* DateTime.now),
            windows: readingWindows(percent, reset),
            planType: plan,
            usageCredits: { ...initial.usageCredits, balance },
            ...(flag ? { rateLimitReached: true as const } : {}),
          };
          provider = {
            ...provider,
            auth: switched ? { ...provider.auth, email: "other@example.com" } : provider.auth,
            usageLimits: next,
          };
          if (flagAge !== undefined) yield* TestClock.adjust(flagAge);
          expect(yield* usage.check({ modelSelection, planUsageOnly: true })).toEqual(
            limited ? { status: "limited", resetAt: reset } : { status: "available" },
          );
          if (rebound !== undefined) {
            yield* TestClock.adjust(1_000);
            provider = {
              ...provider,
              usageLimits: {
                ...next,
                checkedAt: DateTime.formatIso(yield* DateTime.now),
                usageCredits: { ...next.usageCredits, balance: rebound },
              },
            };
            expect(yield* usage.check({ modelSelection, planUsageOnly: true })).toEqual({
              status: "available",
            });
          }
          if (expire) {
            yield* TestClock.setTime(Date.parse(reset));
            expect(yield* usage.check({ modelSelection, planUsageOnly: true })).toEqual({
              status: "available",
            });
          }
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect.each([
    { driver: "codex", model: "gpt-5", windows: [window("secondary", 100)], credits: true },
    {
      driver: "claudeAgent",
      model: "claude-opus-4",
      windows: [window("seven_day", 100), window("monthly_spend", 40)],
      credits: false,
    },
  ] as const)(
    "ignores paid fallback for marked $driver threads",
    ({ driver, model, windows, credits }) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const instanceId = ProviderInstanceId.make(driver);
        const provider = {
          driver,
          instanceId,
          auth: { status: "authenticated", type: "oauth" },
          usageLimits: {
            checkedAt: CHECKED,
            windows,
            ...(credits ? { usageCredits: { hasCredits: true, unlimited: false } } : {}),
          },
        } as unknown as ServerProvider;
        const layer = ThreadUsage.layer.pipe(
          Layer.provide(Settings.layerTest({})),
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([provider]),
                streamChanges: Stream.never,
                refreshUsageLimits: () => Effect.void,
              }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({
                current: Effect.succeed([]),
                streamChanges: Stream.never,
              }),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const usage = yield* ThreadUsage.ThreadUsageCheck;
          const modelSelection = { instanceId, model };
          expect(yield* usage.check({ modelSelection })).toEqual({ status: "available" });
          expect(yield* usage.check({ modelSelection, planUsageOnly: true })).toEqual({
            status: "limited",
            resetAt: RESET,
          });
          yield* TestClock.adjust(1);
          expect(yield* usage.check({ modelSelection, refresh: true })).toEqual({
            status: "unknown",
          });
          if (driver === "codex") {
            expect(
              yield* usage.check({
                modelSelection,
                planUsageOnly: true,
                refresh: true,
                retainCodexExhaustion: true,
              }),
            ).toEqual({ status: "limited", resetAt: RESET });
          }
        }).pipe(Effect.provide(layer));
      }),
  );
});

it.effect.each([
  {
    name: "uses the bound account's reset even when another account has quota",
    boundPresent: true,
    refresh: false,
    expected: { status: "limited", resetAt: RESET },
  },
  {
    name: "does not wake early using the only remaining account's quota",
    boundPresent: false,
    refresh: false,
    expected: { status: "unknown" },
  },
  {
    name: "ignores the only remaining account's quota after refreshing the limits",
    boundPresent: false,
    refresh: true,
    expected: { status: "unknown" },
  },
  {
    name: "leaves quota unknown when the session's binding cannot be checked",
    boundPresent: false,
    refresh: false,
    lookupUnavailable: true,
    expected: { status: "unknown" },
  },
])("$name", ({ boundPresent, refresh, expected, lookupUnavailable }) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const instanceId = ProviderInstanceId.make("claude");
    const endpoint = "https://proxy.example";
    const provider = {
      instanceId,
      driver: "claudeAgent",
      auth: { status: "authenticated", type: "customEndpoint", endpoint },
    } as unknown as ServerProvider;
    const boundAccount = "account-0000000000000001";
    const hub = {
      id: "hub",
      label: "Fixture",
      kind: "cliproxy",
      origin: endpoint,
      checkedAt: CHECKED,
      accounts: [
        {
          id: "A",
          driver: "claudeAgent",
          routerAlias: boundAccount,
          usageLimits: { checkedAt: CHECKED, windows: [window("seven_day", 100)] },
        },
        {
          id: "B",
          driver: "claudeAgent",
          routerAlias: "account-0000000000000002",
          usageLimits: { checkedAt: CHECKED, windows: [window("seven_day", 20)] },
        },
      ].filter((account) => boundPresent || account.routerAlias !== boundAccount),
    } as unknown as UsageLimitSourceSnapshot;
    const layer = ThreadUsage.layer.pipe(
      Layer.provide(Settings.layerTest({})),
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(ProviderRegistry.ProviderRegistry)({
            getProviders: Effect.succeed([provider]),
            streamChanges: Stream.never,
          }),
          Layer.mock(UsageLimitSources.UsageLimitSources)({
            current: Effect.succeed([hub]),
            refresh: Effect.void,
            streamChanges: Stream.never,
            hub: () => Effect.succeed({} as never),
            routerAlias: () => Effect.succeed((alias: string) => alias),
            nextPick: (_, input) =>
              Effect.sync(() => {
                expect(input.session).toBe("conversation");
                if (lookupUnavailable) return null;
                return {
                  owner: null,
                  basis: "conversation",
                  current: null,
                  account: boundAccount,
                  resetsAt: null,
                  kind: null,
                  switchBelowContextTokens: null,
                };
              }),
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const usage = yield* ThreadUsage.ThreadUsageCheck;
      expect(
        yield* usage.check({
          modelSelection: { instanceId, model: "claude-opus-4" },
          nativeSession: "conversation",
          refresh,
        }),
      ).toEqual(expected);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("uses scoped router quota for an expected reset and its early release", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const instanceId = ProviderInstanceId.make("codex");
    const endpoint = "https://proxy.example";
    const provider = {
      instanceId,
      driver: "codex",
      auth: { status: "authenticated", type: "customEndpoint", endpoint },
    } as unknown as ServerProvider;
    const account = "account-0000000000000001";
    let exhausted = true;
    let previewCalls = 0;
    let expectationActive = false;
    let flag = false;
    let effectiveMode: "full" | "drain" | undefined;
    const policy = {
      enabled: true,
      revision: "fixture",
      expected_resets: [{ window: "7d" as const, expected_at: RESET, source: "fixture" }],
    };
    const hub = {
      id: "hub",
      label: "Fixture",
      kind: "cliproxy",
      origin: endpoint,
      checkedAt: CHECKED,
      codexCreditPolicy: policy,
      accounts: [
        {
          id: "C",
          driver: "codex",
          routerAlias: account,
          usageLimits: {
            checkedAt: CHECKED,
            windows: [window("secondary", 100)],
            usageCredits: { hasCredits: true, unlimited: false },
          },
        },
      ],
    } as unknown as UsageLimitSourceSnapshot;
    const layer = ThreadUsage.layer.pipe(
      Layer.provide(Settings.layerTest({})),
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(ProviderRegistry.ProviderRegistry)({
            getProviders: Effect.succeed([provider]),
            streamChanges: Stream.never,
          }),
          Layer.mock(UsageLimitSources.UsageLimitSources)({
            current: Effect.sync(() => [
              {
                ...hub,
                accounts: hub.accounts.map((entry) =>
                  flag
                    ? {
                        ...entry,
                        usageLimits: {
                          ...entry.usageLimits,
                          rateLimitReached: true as const,
                          windows: [window("secondary", 99)],
                        },
                      }
                    : entry,
                ),
                codexCreditPolicy: {
                  ...policy,
                  mode: "full",
                  expected_resets: expectationActive ? policy.expected_resets : [],
                  ...(effectiveMode === undefined
                    ? {}
                    : { effective_modes: { [account]: effectiveMode } }),
                },
              },
            ]),
            refresh: Effect.void,
            streamChanges: Stream.never,
            hub: () => Effect.succeed({ url: endpoint, managementKey: "fixture" }),
            routerAlias: () => Effect.succeed((value) => value),
            nextPick: () =>
              Effect.sync(() => {
                previewCalls += 1;
                return {
                  account,
                  owner: null,
                  current: null,
                  kind: null,
                  basis: null,
                  resetsAt: RESET,
                  switchBelowContextTokens: null,
                  codexQuota: {
                    account,
                    protected: true,
                    state: exhausted ? "limited" : "available",
                    reset_at: RESET,
                    expected_at: RESET,
                    expires_at: "2026-12-04T12:00:00Z",
                    hold_for_expectation: exhausted,
                    revision: exhausted ? "exhausted" : "refilled",
                  },
                };
              }),
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const usage = yield* ThreadUsage.ThreadUsageCheck;
      const modelSelection = { instanceId, model: "gpt-5" };
      expect(yield* usage.check({ modelSelection })).toEqual({ status: "available" });
      effectiveMode = "full";
      expect(yield* usage.check({ modelSelection })).toEqual({ status: "limited", resetAt: RESET });
      effectiveMode = "drain";
      expect(yield* usage.check({ modelSelection })).toEqual({ status: "available" });
      flag = true;
      yield* TestClock.adjust(180_000);
      for (const mode of ["full", "drain"] as const) {
        effectiveMode = mode;
        expect(yield* usage.check({ modelSelection })).toEqual({
          status: "limited",
          resetAt: RESET,
        });
      }
      flag = false;
      expect(previewCalls).toBe(0);
      expectationActive = true;
      expect(yield* usage.check({ modelSelection })).toEqual({
        status: "limited",
        resetAt: RESET,
        expectation: { at: RESET, expiresAt: "2026-12-04T12:00:00Z" },
      });
      expect(yield* usage.check({ modelSelection, allowCodexCredits: true })).toEqual({
        status: "available",
      });
      exhausted = false;
      expect(yield* usage.check({ modelSelection })).toEqual({
        status: "available",
      });
    }).pipe(Effect.provide(layer));
  }),
);
