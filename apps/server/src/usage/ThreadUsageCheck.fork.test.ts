import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as AdmissionProbe from "./CodexAdmissionProbe.fork.ts";
import { describe, expect, it } from "@effect/vitest";
import {
  ProviderInstanceId,
  ProviderDriverKind,
  UsageLimitSourceId,
  type ServerProvider,
  type ServerProviderUsageWindow,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { codexRateLimitsToLimits } from "../provider/codexUsageLimits.ts";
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
const brokerLayer = AdmissionProbe.layer.pipe(Layer.provide(NodeCrypto.layer));

it.effect.each([
  ["free", 100, true, RESET],
  ["go", 100, true, RESET],
  ["free", 100, false, null],
  ["plus", undefined, true, "2026-11-30T03:15:00.000Z"],
  ["plus", undefined, false, null],
] as const)(
  "checks a fresh %s native probe with use %s and backend flag %s",
  ([planType, percent, flag, expiresAt]) =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const probe = yield* AdmissionProbe.CodexAdmissionProbe;
        const usage = yield* ThreadUsage.ThreadUsageCheck;
        const limits = codexRateLimitsToLimits({
          checkedAt: CHECKED,
          snapshot: {
            planType,
            ...(percent === undefined
              ? {}
              : { primary: { usedPercent: percent, resetsAt: Date.parse(RESET) / 1_000 } }),
            rateLimitReachedType: flag ? "rate_limit_reached" : null,
          },
        });
        if (percent !== undefined) expect(limits.windows[0]?.kind).toBe("monthly");
        yield* probe.register(codex, {
          key: "codex-home",
          configuration: "config",
          epoch: Effect.succeed("login"),
          route: () => Effect.succeed({}),
          read: () =>
            Effect.succeed({
              usageLimits: limits,
              auth: { email: "test@example.test", workspaceId: "workspace" },
            }),
        });
        for (const planUsageOnly of [true, false]) {
          expect(
            yield* usage.check({ modelSelection, planUsageOnly, cwd: "/workspace" }),
          ).toMatchObject(
            expiresAt
              ? {
                  status: "limited",
                  evidenceExpiresAt: expiresAt,
                  // A windowless flag gives no reset; its recheck time isn't one.
                  resetAt: percent === undefined ? null : expiresAt,
                }
              : { status: "available" },
          );
        }
      }),
    ).pipe(
      Effect.provide(
        ThreadUsage.layer.pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              brokerLayer,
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
        const broker = yield* AdmissionProbe.CodexAdmissionProbe;
        yield* broker.register(codex, {
          key: "native-credential",
          configuration: "hub-default",
          epoch: Effect.succeed("login"),
          read: (_, __, nativeRoute) => {
            expect(nativeRoute).toBe(true);
            return Effect.succeed({
              usageLimits: {
                planType: "plus",
                checkedAt: CHECKED,
                windows: [],
                rateLimitReached: true,
              },
              auth: { email: "native@example.test", workspaceId: "native" },
            });
          },
        });
        const layer = ThreadUsage.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(AdmissionProbe.CodexAdmissionProbe, {
                ...broker,
                route: (_, cwd) =>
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
            status: "limited",
            route: "native",
            nativeRoute: true,
            context: { route: "native" },
          });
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
    ).pipe(Effect.provide(brokerLayer)),
);
