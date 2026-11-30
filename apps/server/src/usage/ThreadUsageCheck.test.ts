import { describe, expect, it } from "@effect/vitest";
import {
  ProviderInstanceId,
  type ServerProvider,
  type ServerProviderUsageWindow,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ThreadUsage from "./ThreadUsageCheck.ts";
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
        }).pipe(Effect.provide(layer));
      }),
  );
});

it.effect("ignores quota on another account when the router owns a Claude conversation", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const instanceId = ProviderInstanceId.make("claude");
    const endpoint = "https://proxy.example";
    const provider = {
      instanceId,
      driver: "claudeAgent",
      auth: { status: "authenticated", type: "customEndpoint", endpoint },
    } as unknown as ServerProvider;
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
          routerAlias: "account-0000000000000001",
          usageLimits: { checkedAt: CHECKED, windows: [window("seven_day", 100)] },
        },
        {
          id: "B",
          driver: "claudeAgent",
          routerAlias: "account-0000000000000002",
          usageLimits: { checkedAt: CHECKED, windows: [window("seven_day", 20)] },
        },
      ],
    } as unknown as UsageLimitSourceSnapshot;
    const layer = ThreadUsage.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(ProviderRegistry.ProviderRegistry)({
            getProviders: Effect.succeed([provider]),
            streamChanges: Stream.never,
          }),
          Layer.mock(UsageLimitSources.UsageLimitSources)({
            current: Effect.succeed([hub]),
            streamChanges: Stream.never,
            hub: () => Effect.succeed({} as never),
            routerAlias: () => Effect.succeed((alias: string) => alias),
            nextPick: (_, input) =>
              Effect.sync(() => {
                expect(input.session).toBe("conversation");
                return {
                  owner: "account-0000000000000001",
                  basis: null,
                  current: null,
                  account: null,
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
        }),
      ).toEqual({ status: "limited", resetAt: RESET });
    }).pipe(Effect.provide(layer));
  }),
);
