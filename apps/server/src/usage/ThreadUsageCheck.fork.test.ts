import * as CodexLaunchRoutes from "./CodexLaunchRoutes.fork.ts";
import { describe, expect, it } from "@effect/vitest";
import { ProviderInstanceId, ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import {
  RouterAccountAlias,
  type ServerProviderUsageWindow,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { codexUsageAdmission } from "./codexUsageAdmission.fork.ts";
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
  it.effect("ignores paid fallback for marked Claude threads", () =>
    Effect.gen(function* () {
      const driver = "claudeAgent";
      const model = "claude-opus-4";
      const windows = [window("seven_day", 100), window("monthly_spend", 40)];
      yield* TestClock.setTime(NOW);
      const instanceId = ProviderInstanceId.make(driver);
      const provider = {
        driver,
        instanceId,
        auth: { status: "authenticated", type: "oauth" },
        usageLimits: {
          checkedAt: CHECKED,
          windows,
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

it.effect("corroborates only a fresh account-wide Claude reset on the automatic warm route", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const instanceId = ProviderInstanceId.make("claudeAgent");
    const endpoint = "https://hub.test";
    const alias = RouterAccountAlias.make("account-1111111111111111");
    const provider = {
      driver: "claudeAgent",
      instanceId,
      auth: { status: "authenticated", type: "customEndpoint", endpoint },
    } as ServerProvider;
    let windows = [window("seven_day", 100)];
    let basis = "earliest";
    let resetsAt = RESET;
    let blocked = true;
    const snapshot = (): UsageLimitSourceSnapshot => ({
      id: UsageLimitSourceId.make("fixture"),
      kind: "cliproxy",
      label: "Hub",
      origin: endpoint,
      checkedAt: CHECKED,
      accounts: [
        {
          id: "account",
          driver: ProviderDriverKind.make("claudeAgent"),
          routerAlias: alias,
          usageLimits: { checkedAt: CHECKED, windows },
        },
      ],
    });
    const layer = ThreadUsage.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(ProviderRegistry.ProviderRegistry)({
            getProviders: Effect.succeed([provider]),
            streamChanges: Stream.never,
          }),
          Layer.mock(UsageLimitSources.UsageLimitSources)({
            current: Effect.sync(() => [snapshot()]),
            refresh: Effect.void,
            streamChanges: Stream.never,
            hub: () =>
              Effect.succeed({
                kind: "cliproxy",
                url: endpoint,
                managementKey: "test",
                enabled: true,
              }),
            nextPick: (_, request) => {
              expect(request).toMatchObject({
                session: "native",
                keepWarm: true,
                coordinator: true,
              });
              return Effect.succeed({
                account: alias,
                owner: null,
                resetsAt,
                basis,
                current: null,
                kind: null,
                switchBelowContextTokens: null,
                ...(blocked ? { blocked: true as const } : {}),
              });
            },
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const usage = yield* ThreadUsage.ThreadUsageCheck;
      const input = {
        modelSelection: { instanceId, model: "claude-opus-4" },
        planUsageOnly: true,
        nativeSession: "native",
        coordinator: true,
        refresh: true,
        switchAdvisory: true,
      } as const;
      const read = usage.check(input);
      expect(yield* read).toMatchObject({
        status: "limited",
        claudeSwitchAdvisory: {
          instanceId,
          accountId: "account",
          nativeSession: "native",
          coordinator: true,
          checkedAt: NOW,
          retry: Date.parse(RESET),
        },
      });
      expect(yield* usage.check({ ...input, planUsageOnly: false })).toEqual({ status: "unknown" });
      windows = [window("seven_day_opus", 100)];
      expect(yield* read).toEqual({ status: "unknown" });
      windows = [window("seven_day", 20)];
      expect(yield* read).toEqual({ status: "unknown" });
      windows = [window("seven_day", 100)];
      basis = "pinned";
      expect(yield* read).toEqual({ status: "unknown" });
      basis = "earliest";
      blocked = false;
      expect(yield* read).toEqual({ status: "unknown" });
      blocked = true;
      resetsAt = "2026-11-30T04:00:00.000Z";
      expect(yield* read).toEqual({ status: "unknown" });
      resetsAt = RESET;
      yield* TestClock.adjust(1);
      expect(yield* read).toEqual({ status: "unknown" });
    }).pipe(Effect.provide(layer));
  }),
);

const codex = ProviderInstanceId.make("codex");
const modelSelection = { instanceId: codex, model: "gpt-5" };
const codexProvider = (usageLimits?: ServerProvider["usageLimits"], endpoint?: string) =>
  ({
    instanceId: codex,
    driver: "codex",
    auth: {
      status: "authenticated",
      ...(endpoint ? { type: "customEndpoint", endpoint } : { type: "chatgpt" }),
    },
    usageLimits,
  }) as ServerProvider;
it.effect.each([true, false])(
  "starts a direct login that has no plan usage left like upstream (plan-only: %s)",
  (planUsageOnly) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      yield* (yield* CodexLaunchRoutes.CodexLaunchRoutes).register(codex, () => Effect.succeed({}));
      const usage = yield* ThreadUsage.ThreadUsageCheck;
      const reading = yield* usage.check({ modelSelection, planUsageOnly, cwd: "/workspace" });
      expect(reading).toMatchObject({
        status: "unknown",
        route: "native",
        nativeRoute: true,
        context: { route: "native", generation: "direct" },
      });
      const admission = { now: NOW, paused: false, wait: "default", quota: reading } as const;
      expect(codexUsageAdmission(admission).kind).toBe("allow");
    }).pipe(
      Effect.scoped,
      Effect.provide(
        ThreadUsage.layer.pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              CodexLaunchRoutes.layer,
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([
                  codexProvider({
                    checkedAt: CHECKED,
                    windows: [window("secondary", 100)],
                    rateLimitReached: true,
                  }),
                ]),
                streamChanges: Stream.never,
              }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({
                current: Effect.succeed([]),
                streamChanges: Stream.never,
              }),
            ),
          ),
        ),
      ),
    ),
);

it.effect(
  "makes the versioned, funding-aware preview authoritative across outages and account replacement",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const endpoint = "https://hub.test";
        const sourceId = UsageLimitSourceId.make("fixture");
        const otherEndpoint = "https://other-hub.test";
        const otherSourceId = UsageLimitSourceId.make("other");
        const switchingCwd = "/switching-workspace";
        let switchingRoute: string | null = null;
        const auth = codexProvider().auth;
        let workspaceRoute: string | undefined = endpoint;
        let recovered: string | undefined;
        let freshAt: string | undefined;
        let accountEmail = "first@example.test";
        const snapshot = (): UsageLimitSourceSnapshot => ({
          id: sourceId,
          kind: "cliproxy",
          label: "Hub",
          origin: endpoint,
          checkedAt: CHECKED,
          accounts: [
            {
              id: "same-file.json",
              routerAlias: "account-1111111111111111",
              driver: ProviderDriverKind.make("codex"),
              email: accountEmail,
              workspaceId: "same-workspace",
              usageLimits: {
                checkedAt: CHECKED,
                windows: [window("secondary", 100)],
                rateLimitReached: true,
              },
            },
          ],
        });
        const seen: unknown[] = [];
        let state: "unknown" | "available" | "limited" | "legacy" | "timeout" = "legacy";
        const layer = ThreadUsage.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(CodexLaunchRoutes.CodexLaunchRoutes, {
                register: () => Effect.void,
                read: (_, cwd) =>
                  Effect.sync(() => {
                    const route = cwd === switchingCwd ? switchingRoute : workspaceRoute;
                    return route === undefined
                      ? null
                      : route === null
                        ? {}
                        : { openai_base_url: route };
                  }),
              }),
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([{ ...codexProvider(undefined, endpoint), auth }]),
                streamChanges: Stream.never,
              }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({
                current: Effect.sync(snapshot).pipe(
                  Effect.map((source) => [
                    source,
                    { ...source, id: otherSourceId, origin: otherEndpoint },
                  ]),
                ),
                streamChanges: Stream.never,
                routerAlias: () => Effect.succeed((name) => name),
                hub: (id) =>
                  Effect.succeed({
                    kind: "cliproxy",
                    url: id === otherSourceId ? otherEndpoint : endpoint,
                    managementKey: "test",
                    enabled: true,
                  }),
                nextPick: (config, request) =>
                  Effect.suspend(() => {
                    seen.push(request);
                    if (state === "timeout" || config.url === otherEndpoint) return Effect.never;
                    const projection =
                      state === "legacy"
                        ? {
                            codexQuota: {
                              protected: true,
                              state: "available" as const,
                              hold_for_expectation: false,
                              revision: "flat-credit-sample",
                              ...(freshAt === undefined
                                ? {}
                                : { fresh_windows: { "5h": freshAt, "7d": freshAt } }),
                            },
                          }
                        : {
                            codexAdmission: {
                              version: 1 as const,
                              state,
                              generation: "router-credential-1",
                              expires_at: RESET,
                            },
                          };
                    return Effect.succeed({
                      ...(request.recoverAfter !== undefined && recovered ? { recovered } : {}),
                      account: "first",
                      owner: null,
                      resetsAt: null,
                      basis: null,
                      kind: null,
                      current: null,
                      switchBelowContextTokens: null,
                      ...projection,
                    });
                  }),
              }),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const usage = yield* ThreadUsage.ThreadUsageCheck;
          const planOnly = { modelSelection, planUsageOnly: true, cwd: "/hub-workspace" };
          const credits = {
            cwd: "/hub-workspace",
            modelSelection,
            allowCodexCredits: true,
            retry: true,
            nativeSession: "session",
          };
          expect(yield* usage.check(planOnly)).toMatchObject({ status: "unknown" });
          recovered = "account-2222222222222222";
          expect(
            (yield* usage.check({ ...planOnly, recoverAfter: NOW - 1 })).recovered,
          ).toBeUndefined();
          recovered = "account-1111111111111111";
          expect((yield* usage.check({ ...planOnly, recoverAfter: NOW - 1 })).recovered).toBe(
            recovered,
          );
          recovered = undefined;
          state = "limited";
          expect(yield* usage.check(planOnly)).toMatchObject({
            status: "limited",
            evidenceExpiresAt: RESET,
            context: { route: "hub", funding: "plan-only" },
          });
          expect(yield* usage.check({ ...credits, worker: true })).toMatchObject({
            status: "limited",
            context: { route: "hub", funding: "credit-enabled", grant: true, retry: true },
          });
          expect(seen.at(-1)).toMatchObject({
            session: "session",
            worker: true,
            codexAdmission: {
              planOnly: false,
              allowCredits: true,
              defaultProtection: false,
              retry: true,
            },
          });
          const held = yield* usage.check(planOnly);
          expect(held).toMatchObject({ status: "limited", route: "hub" });
          const heldIdentity = held.context?.sourceIdentity;
          expect(heldIdentity).toMatch(/^[0-9a-f]{32}$/);
          expect(yield* usage.check({ ...planOnly, cwd: switchingCwd })).toMatchObject({
            status: "unknown",
            route: "native",
            nativeRoute: true,
            context: { route: "native" },
          });
          // Only a proxy can prove that a refused launch has recovered.
          const direct = { ...planOnly, cwd: switchingCwd, recoverAfter: NOW - 1 };
          expect(yield* usage.check(direct)).toMatchObject({ status: "unknown", route: "native" });
          // A preview that never answers is unknown, with nothing retained from earlier ones.
          switchingRoute = otherEndpoint;
          const other = yield* usage
            .check({ ...planOnly, cwd: switchingCwd })
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* TestClock.adjust("3 seconds");
          expect(yield* Fiber.join(other)).toMatchObject({
            status: "unknown",
            context: { route: "hub", sourceId: otherSourceId },
          });
          // A failed launch read has no route and no context.
          const previews = seen.length;
          workspaceRoute = undefined;
          expect(yield* usage.check(planOnly)).toEqual({ status: "unknown", config: null });
          expect(seen).toHaveLength(previews);
          workspaceRoute = endpoint;
          state = "legacy";
          expect(yield* usage.check(planOnly)).toMatchObject({
            status: "unknown",
            context: { sourceIdentity: heldIdentity },
          });
          // Held runs share one read of the pool, which only says that a full check is worth making.
          const look = Effect.all(
            Array.from({ length: 20 }, () => usage.freshCodexPlan!(modelSelection.instanceId)),
            { concurrency: "unbounded" },
          );
          const looks = Effect.gen(function* () {
            const before = seen.length;
            const fiber = yield* look.pipe(Effect.forkChild({ startImmediately: true }));
            yield* TestClock.adjust("3 seconds");
            const found = new Set(yield* Fiber.join(fiber));
            return { found: [...found], reads: seen.slice(before) };
          });
          freshAt = DateTime.formatIso(yield* DateTime.now);
          const reads = [{ provider: "codex" }, { provider: "codex" }];
          expect(yield* looks).toEqual({ found: [true], reads });
          freshAt = undefined;
          expect(yield* looks).toEqual({ found: [true], reads: [] });
          yield* TestClock.adjust("30 seconds");
          expect(yield* looks).toEqual({ found: [false], reads });
          // Replacing the pool's account changes the source identity a hold compares.
          accountEmail = "replacement@example.test";
          const replaced = yield* usage.check(planOnly);
          expect(replaced.context?.sourceIdentity).not.toBe(heldIdentity);
          state = "available";
          expect(yield* usage.check(planOnly)).toMatchObject({ status: "available" });
          workspaceRoute = "https://unsupported.test";
          expect(yield* usage.check(planOnly)).toMatchObject({ status: "unknown", route: "other" });
          workspaceRoute = endpoint;
          yield* TestClock.setTime(Date.parse(RESET));
          expect(yield* usage.check(credits)).toMatchObject({ status: "unknown" });
        }).pipe(Effect.provide(layer));
      }),
    ),
);

// 2026-12-22: a Codex subagent allowed to use credits waited for a plan reset four days away, with
// about 15,000 credits left. Its proxy could only attest plan windows, which had no room.
const LAUNCH = { recoverAfter: NOW - 60_000 };
const CREDITS = { ...LAUNCH, allowCodexCredits: true };
const aliasOf = (index: number) => RouterAccountAlias.make(`account-${String(index).repeat(16)}`);
const chosen = (index: number) => ({
  sourceId: UsageLimitSourceId.make("fixture"),
  account: aliasOf(index),
  stall: false,
});
it.effect.each([
  { name: "exactly enough", credits: [1_000], input: CREDITS, starts: true },
  { name: "just too few", credits: [999.99], input: CREDITS, starts: false },
  { name: "no balance", credits: [undefined], input: CREDITS, starts: false },
  {
    name: "a failing poll",
    credits: [15_000],
    age: 25 * 60_000 + 1,
    input: CREDITS,
    starts: false,
  },
  { name: "the slowest poll", credits: [15_000], age: 22 * 60_000, input: CREDITS, starts: true },
  { name: "a future reading", credits: [15_000], age: -1, input: CREDITS, starts: false },
  { name: "one low account", credits: [15_000, 10], input: CREDITS, starts: false },
  {
    name: "only an ended account low",
    credits: [15_000, 10],
    ended: 1,
    input: CREDITS,
    starts: true,
  },
  {
    name: "a chosen account with enough",
    credits: [15_000, 10],
    input: { ...CREDITS, accountChoice: chosen(0) },
    starts: true,
  },
  {
    name: "a chosen account that is low",
    credits: [15_000, 10],
    input: { ...CREDITS, accountChoice: chosen(1) },
    starts: false,
  },
  {
    name: "a plan-only run",
    credits: [15_000],
    input: { ...LAUNCH, planUsageOnly: true },
    starts: false,
  },
  { name: "a run with no funding mark", credits: [15_000], input: LAUNCH, starts: false },
  {
    name: "a check outside the launch queue",
    credits: [15_000],
    input: { allowCodexCredits: true },
    starts: false,
  },
  {
    name: "a proxy that reports a limit",
    credits: [15_000],
    limited: true,
    input: CREDITS,
    starts: false,
  },
])(
  "credits release a held launch, $name: $starts",
  ({ credits, age = 0, ended, input, limited, starts }) =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const endpoint = "https://hub.test";
        const layer = ThreadUsage.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(CodexLaunchRoutes.CodexLaunchRoutes, {
                register: () => Effect.void,
                read: () => Effect.succeed({ openai_base_url: endpoint }),
              }),
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([codexProvider(undefined, endpoint)]),
                streamChanges: Stream.never,
              }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({
                current: Effect.succeed([
                  {
                    id: UsageLimitSourceId.make("fixture"),
                    kind: "cliproxy",
                    label: "Hub",
                    origin: endpoint,
                    checkedAt: CHECKED,
                    accounts: credits.map((balance, index) => ({
                      id: `account-${index}.json`,
                      routerAlias: aliasOf(index),
                      driver: ProviderDriverKind.make("codex"),
                      email: `account-${index}@example.test`,
                      ...(ended === index ? { subscriptionEndsAt: CHECKED } : {}),
                      usageLimits: {
                        checkedAt: DateTime.formatIso(DateTime.makeUnsafe(NOW - age)),
                        windows: [window("primary", 100)],
                        usageCredits: {
                          hasCredits: true,
                          unlimited: false,
                          ...(balance === undefined ? {} : { balance }),
                        },
                      },
                    })),
                  },
                ]),
                streamChanges: Stream.never,
                routerAlias: () => Effect.succeed((name) => name),
                hub: () =>
                  Effect.succeed({
                    kind: "cliproxy",
                    url: endpoint,
                    managementKey: "test",
                    enabled: true,
                  }),
                // The deployed router names no account once every plan is used up.
                nextPick: () =>
                  Effect.succeed({
                    account: null,
                    owner: null,
                    resetsAt: null,
                    basis: null,
                    kind: null,
                    current: null,
                    switchBelowContextTokens: null,
                    ...(limited
                      ? {
                          codexAdmission: {
                            version: 1 as const,
                            state: "limited" as const,
                            generation: "router-credential-1",
                            expires_at: RESET,
                          },
                        }
                      : {}),
                  }),
              }),
            ),
          ),
        );
        const usage = yield* ThreadUsage.ThreadUsageCheck.pipe(Effect.provide(layer));
        const read = yield* usage.check({ ...input, modelSelection, cwd: "/workspace" });
        expect(read.recovered !== undefined).toBe(starts);
        expect(read.context?.sourceIdentity).toBeDefined();
        if (starts) expect(read.status).toBe("available");
      }),
    ),
);
