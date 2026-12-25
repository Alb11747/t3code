import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";
import * as UsageResetSnoozeService from "./UsageResetSnoozeService.fork.ts";

const NOW = Date.parse("2026-11-12T12:00:00.000Z");
const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
const at = (hours: number) => iso(NOW + hours * 3_600_000);
const window = (id: string, usedPercent: number, resetsAt: string) => ({
  id,
  kind: id === "five_hour" ? ("session" as const) : ("weekly" as const),
  label: id,
  usedPercent,
  resetsAt,
});

const claude = (auth: Record<string, unknown>, windows: ReturnType<typeof window>[]) =>
  ({
    instanceId: "claude",
    driver: "claudeAgent",
    auth: { status: "authenticated", ...auth },
    usageLimits: { checkedAt: at(0), windows },
  }) as unknown as ServerProvider;

// Another hub account recovers sooner than the one the router reports.
const hub = [
  {
    id: "hub",
    kind: "cliproxy",
    origin: "http://hub.test",
    label: "Hub",
    checkedAt: at(0),
    accounts: [
      {
        id: "claude-soon.json",
        driver: "claudeAgent",
        usageLimits: { checkedAt: at(0), windows: [window("five_hour", 100, at(1))] },
      },
      {
        id: "claude-last.json",
        routerAlias: "last",
        driver: "claudeAgent",
        usageLimits: {
          checkedAt: at(0),
          windows: [window("five_hour", 20, at(2)), window("seven_day", 30, at(50))],
        },
      },
      {
        id: "claude-weekly-only.json",
        routerAlias: "weekly-only",
        driver: "claudeAgent",
        usageLimits: { checkedAt: at(0), windows: [window("seven_day", 30, at(40))] },
      },
    ],
  },
] as unknown as ReadonlyArray<UsageLimitSourceSnapshot>;

function resolve(input: {
  readonly provider: ServerProvider;
  readonly pick: { readonly resetsAt: string | null; readonly lastAccount?: string } | null;
  readonly hubs?: ReadonlyArray<UsageLimitSourceSnapshot>;
}) {
  const asked: Array<
    Parameters<UsageLimitSources.UsageLimitSources["Service"]["nextPickReset"]>[0]
  > = [];
  return Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const service = yield* UsageResetSnoozeService.make;
    const result = yield* service
      .resolve({
        threadId: "thread-1" as never,
        modelSelection: { instanceId: "claude" as never, model: "claude-opus-5-5" },
      })
      .pipe(Effect.result);
    return { result, asked };
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed([input.provider]),
        }),
        Layer.mock(UsageLimitSources.UsageLimitSources)({
          current: Effect.succeed(input.hubs ?? hub),
          nextPickReset: (request) => {
            asked.push(request);
            return Effect.succeed(input.pick && { lastAccount: "next", ...input.pick });
          },
          routerAlias: () => Effect.succeed((alias: string) => alias),
        }),
        Layer.mock(Orchestrator.OrchestratorV2)({
          resolveMessageProviderThread: () =>
            Effect.succeed({ nativeThreadRef: { nativeId: "native-session" } } as never),
        }),
      ),
    ),
  );
}

describe("UsageResetSnoozeService", () => {
  it.effect("uses a native account's own blocking reset", () =>
    Effect.gen(function* () {
      const { result, asked } = yield* resolve({
        provider: claude({}, [window("five_hour", 100, at(3))]),
        pick: { resetsAt: at(9) },
      });
      expect(result).toMatchObject({
        _tag: "Success",
        success: { resetsAt: at(3), basis: "account" },
      });
      expect(asked).toEqual([]);
    }),
  );

  it.effect("uses the router's account behind a gateway, not the soonest hub account", () =>
    Effect.gen(function* () {
      const { result, asked } = yield* resolve({
        // Streamed windows from the last account served must not win over the router.
        provider: claude({ type: "customEndpoint", endpoint: "http://hub.test" }, [
          window("five_hour", 10, at(2)),
        ]),
        pick: { resetsAt: at(4) },
      });
      expect(result).toMatchObject({
        _tag: "Success",
        success: { resetsAt: at(4), basis: "router" },
      });
      expect(asked).toEqual([
        {
          sourceId: "hub",
          provider: "claude",
          model: "claude-opus-5-5",
          session: "native-session",
        },
      ]);
    }),
  );

  it.effect("falls back to the soonest hub reset when the hub cannot preview picks", () =>
    Effect.gen(function* () {
      const { result } = yield* resolve({
        provider: claude({ type: "customEndpoint", endpoint: "http://hub.test" }, []),
        pick: null,
      });
      expect(result).toMatchObject({
        _tag: "Success",
        success: { resetsAt: at(1), basis: "soonest", accountLabel: "claude-soon", windows: [] },
      });
    }),
  );

  it.effect("offers a lone hub account's windows when the hub cannot preview picks", () =>
    Effect.gen(function* () {
      const { result } = yield* resolve({
        provider: claude({ type: "customEndpoint", endpoint: "http://hub.test" }, [
          window("five_hour", 10, at(3)),
        ]),
        pick: null,
        hubs: [{ ...hub[0]!, accounts: [hub[0]!.accounts[2]!] }],
      });
      expect(result).toMatchObject({
        _tag: "Success",
        success: { basis: "soonest", windows: [{ window: "weekly", resetsAt: at(40) }] },
      });
    }),
  );

  it.effect("still offers known windows when the router's overall reset is unknown", () =>
    Effect.gen(function* () {
      const { result } = yield* resolve({
        provider: claude({ type: "customEndpoint", endpoint: "http://hub.test" }, []),
        pick: { resetsAt: null, lastAccount: "last" },
      });
      expect(result._tag).toBe("Success");
      if (result._tag !== "Success") return;
      expect(result.success.resetsAt).toBeUndefined();
      expect(result.success.windows).toEqual([
        { window: "session", resetsAt: at(2) },
        { window: "weekly", resetsAt: at(50) },
      ]);
    }),
  );

  it.effect("fails instead of substituting another account when the picked reset is unknown", () =>
    Effect.gen(function* () {
      const { result } = yield* resolve({
        provider: claude({ type: "customEndpoint", endpoint: "http://hub.test" }, []),
        pick: { resetsAt: null },
      });
      expect(result._tag).toBe("Failure");
    }),
  );
  it.effect("offers each window of a native account with its own reset", () =>
    Effect.gen(function* () {
      const { result } = yield* resolve({
        provider: claude({}, [window("five_hour", 10, at(2)), window("seven_day", 100, at(30))]),
        pick: null,
      });
      expect(result).toMatchObject({
        _tag: "Success",
        success: {
          resetsAt: at(30),
          windows: [
            { window: "session", resetsAt: at(2) },
            { window: "weekly", resetsAt: at(30) },
          ],
        },
      });
    }),
  );

  it.effect.each([
    [
      "last",
      [
        { window: "session", resetsAt: at(2) },
        { window: "weekly", resetsAt: at(50) },
      ],
    ],
    // Neither another hub account's windows nor the gateway's streamed readings count.
    ["weekly-only", [{ window: "weekly", resetsAt: at(40) }]],
  ] as const)("offers the windows of the hub account %s the thread is on", ([alias, windows]) =>
    Effect.gen(function* () {
      const { result } = yield* resolve({
        provider: claude({ type: "customEndpoint", endpoint: "http://hub.test" }, [
          window("five_hour", 10, at(3)),
        ]),
        pick: { resetsAt: at(4), lastAccount: alias },
      });
      expect(result).toMatchObject({
        _tag: "Success",
        success: { resetsAt: at(4), basis: "router", windows },
      });
    }),
  );

  it.effect("does not treat a direct API key as behind a hub", () =>
    Effect.gen(function* () {
      const provider = {
        ...claude({ type: "apiKey" }, []),
        usageLimits: { checkedAt: at(0), windows: [], unavailable: { reason: "unsupported" } },
      } as unknown as ServerProvider;
      const { result, asked } = yield* resolve({ provider, pick: { resetsAt: at(4) } });
      expect(result._tag).toBe("Failure");
      expect(asked).toEqual([]);
    }),
  );

  it.effect("asks the router at the provider endpoint when several hubs list its driver", () =>
    Effect.gen(function* () {
      const { result, asked } = yield* resolve({
        provider: claude({ type: "customEndpoint", endpoint: "http://other.test" }, []),
        pick: { resetsAt: at(4) },
        hubs: [...hub, { ...hub[0]!, id: "other-hub" as never, origin: "http://other.test" }],
      });
      expect(result).toMatchObject({
        _tag: "Success",
        success: { resetsAt: at(4), basis: "router" },
      });
      expect(asked).toMatchObject([{ sourceId: "other-hub" }]);
    }),
  );

  it.effect("ignores the only configured hub when its endpoint differs", () =>
    Effect.gen(function* () {
      const { result, asked } = yield* resolve({
        provider: claude({ type: "customEndpoint", endpoint: "http://other.test" }, []),
        pick: { resetsAt: at(4) },
      });
      expect(result._tag).toBe("Failure");
      expect(asked).toEqual([]);
    }),
  );

  it.effect("refuses a reset when two hubs share the provider endpoint", () =>
    Effect.gen(function* () {
      const { result, asked } = yield* resolve({
        provider: claude({ type: "customEndpoint", endpoint: "http://hub.test" }, []),
        pick: { resetsAt: at(4) },
        hubs: [...hub, { ...hub[0]!, id: "other-hub" as never }],
      });
      expect(result._tag).toBe("Failure");
      expect(asked).toEqual([]);
    }),
  );
});
