import type { ProviderMaintenanceCapabilities } from "./maintenanceResolver.ts";
import { it, assert } from "@effect/vitest";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as ProviderHost from "./ProviderHost.ts";
import { makeManagedServerProvider } from "./managedProvider.ts";

export function runManagedProviderForkSuite({
  refreshedSnapshot,
  maintenanceCapabilities,
  layerProviderHost,
}: {
  refreshedSnapshot: ServerProvider;
  maintenanceCapabilities: ProviderMaintenanceCapabilities;
  layerProviderHost: (input: {
    runBackgroundWork: boolean;
    awaitServerReady: Effect.Effect<void>;
  }) => Layer.Layer<ProviderHost.ProviderHost>;
}) {
  it.effect("preserves a dated plan when the same account's status check omits it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const identity = { status: "authenticated", email: "a@example.com" } as const;
        const knownPlan = {
          ...identity,
          type: "max",
          label: "Max",
          planObservedAt: "2026-04-10T00:05:00.000Z",
        };
        const auth = yield* Ref.make<ServerProvider["auth"]>(identity);
        const provider = yield* makeManagedServerProvider<{ enabled: boolean }>({
          resolveMaintenance: () => Effect.succeed(maintenanceCapabilities),
          getSettings: Effect.succeed({ enabled: true }),
          streamSettings: Stream.empty,
          haveSettingsChanged: () => false,
          initialSnapshot: () => Effect.succeed({ ...refreshedSnapshot, auth: knownPlan }),
          checkProvider: Ref.get(auth).pipe(Effect.map((auth) => ({ ...refreshedSnapshot, auth }))),
          refreshOnInterval: false,
        });
        assert.deepStrictEqual((yield* provider.refresh).auth, knownPlan);

        const apiKeyAuth = { ...identity, type: "apiKey", label: "Claude API Key" };
        yield* Ref.set(auth, apiKeyAuth);
        assert.deepStrictEqual((yield* provider.refresh).auth, apiKeyAuth);
      }),
    ).pipe(
      Effect.provide(
        layerProviderHost({ runBackgroundWork: true, awaitServerReady: Effect.never }),
      ),
    ),
  );

  it.effect.each(["superseded", "current"] as const)(
    "handles a full check for the %s account after an overlapping usage switch",
    (result) =>
      Effect.scoped(
        Effect.gen(function* () {
          const started = yield* Deferred.make<void>();
          const resume = yield* Deferred.make<void>();
          const firstEmail = "a@example.com";
          const nextEmail = "b@example.com";
          const plan = {
            type: "max",
            label: "Max",
            planObservedAt: "2026-04-10T00:05:00.000Z",
          };
          const limits = (checkedAt: string, usedPercent: number) => ({
            checkedAt,
            windows: [{ id: "five_hour", kind: "session" as const, label: "Session", usedPercent }],
          });
          const usageLimits = limits(plan.planObservedAt, 12);
          const fullLimits = limits("2026-04-10T00:06:00.000Z", 40);
          const provider = yield* makeManagedServerProvider<{ enabled: boolean }>({
            resolveMaintenance: () => Effect.succeed(maintenanceCapabilities),
            getSettings: Effect.succeed({ enabled: true }),
            streamSettings: Stream.empty,
            haveSettingsChanged: () => false,
            initialSnapshot: () =>
              Effect.succeed({
                ...refreshedSnapshot,
                auth: { status: "authenticated", email: firstEmail, type: "pro", label: "Pro" },
              }),
            checkProvider: Deferred.succeed(started, undefined).pipe(
              Effect.andThen(Deferred.await(resume)),
              Effect.as({
                ...refreshedSnapshot,
                auth: {
                  status: "authenticated" as const,
                  email: result === "superseded" ? firstEmail : nextEmail,
                },
                usageLimits: fullLimits,
              }),
            ),
            checkUsageLimits: Effect.succeed({ usageLimits, auth: { email: nextEmail, plan } }),
            refreshOnInterval: false,
          });
          const fullProbe = yield* provider.refresh.pipe(Effect.forkChild);
          yield* Deferred.await(started);
          yield* provider.refreshUsage!();
          yield* Deferred.succeed(resume, undefined);
          const fromFull = yield* Fiber.join(fullProbe);
          const latest = yield* provider.getSnapshot;
          assert.deepStrictEqual(fromFull, latest);
          assert.deepStrictEqual(latest.auth, {
            status: "authenticated",
            email: nextEmail,
            ...plan,
          });
          assert.deepStrictEqual(
            latest.usageLimits,
            result === "superseded" ? usageLimits : fullLimits,
          );
        }),
      ).pipe(
        Effect.provide(
          layerProviderHost({ runBackgroundWork: true, awaitServerReady: Effect.never }),
        ),
      ),
  );
}
