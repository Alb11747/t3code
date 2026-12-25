import type { ForkFixtures } from "./ProviderRegistry.test.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ServerProvider } from "@t3tools/contracts/server";
import { checkCodexProviderStatus } from "./CodexProvider.ts";
import * as HubModelAliases from "./HubModelAliases.fork.ts";
import * as ServerConfig from "../config.ts";
import { readProviderStatusCache, resolveProviderStatusCachePath } from "./providerStatusCache.ts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as ProviderInstanceRegistry from "./ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";
import { makeManualOnlyProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
export function runCodexBudget({
  it,
  defaultCodexSettings,
  makeCodexProbeSnapshot,
}: Pick<ForkFixtures, "it" | "defaultCodexSettings" | "makeCodexProbeSnapshot">) {
  it.effect.each([
    { budget: "default", environment: {}, status: "warning", auth: "unknown" },
    {
      budget: "extended",
      environment: { T3CODE_CODEX_PROBE_TIMEOUT_MS: "60000" },
      status: "ready",
      auth: "authenticated",
    },
  ] as const)("reports a slow Codex probe with the $budget budget", (expected) =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const fiber = yield* checkCodexProviderStatus(
        defaultCodexSettings,
        () =>
          Deferred.succeed(started, undefined).pipe(
            Effect.andThen(Effect.sleep("22 seconds")),
            Effect.as(makeCodexProbeSnapshot()),
          ),
        expected.environment,
      ).pipe(Effect.forkChild);
      yield* Deferred.await(started);
      yield* TestClock.adjust("22 seconds");
      const status = yield* Fiber.join(fiber);
      assert.strictEqual(status.status, expected.status);
      assert.strictEqual(status.auth.status, expected.auth);
      if (expected.status === "warning") {
        assert.isTrue(status.installed);
        assert.strictEqual(status.usageLimits?.unavailable?.reason, "probeFailed");
      }
    }),
  );
}

export function runCodexListingExpiry({
  it,
  codexUpdateSnapshot,
  buildRegistryOverSnapshot,
}: Pick<ForkFixtures, "it" | "codexUpdateSnapshot" | "buildRegistryOverSnapshot">) {
  it.effect("keeps omitted Codex models for 24 hours from their last listing", () =>
    Effect.gen(function* () {
      const astra = {
        slug: "gpt-6.2-astra",
        name: "Astra",
        isCustom: false,
        capabilities: null,
      };
      const sol = { slug: "gpt-6.2-sol", name: "Sol", isCustom: false, capabilities: null };
      const listing = (models: ServerProvider["models"]) =>
        DateTime.now.pipe(
          Effect.map((now) => ({
            ...codexUpdateSnapshot("current"),
            checkedAt: DateTime.formatIso(now),
            models,
          })),
        );
      const snapshot = yield* Ref.make<ServerProvider>(yield* listing([astra, sol]));
      const runtimeServices = yield* buildRegistryOverSnapshot(snapshot);

      yield* Effect.gen(function* () {
        const registry = yield* ProviderRegistry.ProviderRegistry;
        const instanceId = ProviderInstanceId.make("codex");
        const publishListingWithoutSol = Effect.gen(function* () {
          const next = yield* listing([astra]);
          yield* Ref.set(snapshot, next);
          const [provider] = yield* registry.refreshInstance(instanceId);
          assert.strictEqual(provider?.checkedAt, next.checkedAt);
          return provider?.models;
        });

        yield* TestClock.adjust("13 minutes");
        assert.deepStrictEqual(yield* publishListingWithoutSol, [astra, sol]);

        const config = yield* ServerConfig.ServerConfig;
        const filePath = yield* resolveProviderStatusCachePath({
          cacheDir: config.providerStatusCacheDir,
          instanceId,
        });
        assert.deepStrictEqual((yield* readProviderStatusCache(filePath))?.models, [astra]);

        yield* TestClock.adjust("23 hours");
        assert.deepStrictEqual(yield* publishListingWithoutSol, [astra, sol]);

        yield* TestClock.adjust("48 minutes");
        assert.deepStrictEqual(yield* publishListingWithoutSol, [astra]);
      }).pipe(Effect.provide(runtimeServices));
    }),
  );
}

export function runHubAliasUpdate({
  it,
  layerUnusedMutator,
}: Pick<ForkFixtures, "it" | "layerUnusedMutator">) {
  it.effect("re-marks and publishes models when a hub's aliases change", () =>
    Effect.gen(function* () {
      const driver = ProviderDriverKind.make("codex");
      const instanceId = ProviderInstanceId.make("codex");
      const model = (slug: string) => ({ slug, name: slug, isCustom: false, capabilities: null });
      const provider = {
        instanceId,
        driver,
        status: "ready",
        enabled: true,
        installed: true,
        auth: { status: "authenticated" },
        checkedAt: "2026-11-14T00:00:00.000Z",
        version: "1.0.0",
        models: [model("gpt-6.1-sol"), model("gpt-6-sol")],
        slashCommands: [],
        skills: [],
      } as const satisfies ServerProvider;
      const instance: ProviderInstance = {
        instanceId,
        driverKind: driver,
        continuationIdentity: { driverKind: driver, continuationKey: "codex:instance:codex" },
        displayName: undefined,
        enabled: true,
        snapshot: {
          resolveMaintenance: () =>
            Effect.succeed(
              makeManualOnlyProviderMaintenanceCapabilities({
                provider: driver,
                packageName: null,
              }),
            ),
          getSnapshot: Effect.succeed(provider),
          refresh: Effect.succeed(provider),
          streamChanges: Stream.empty,
          applyUsageLimits: () => Effect.void,
        },
        orchestrationAdapter: {} as ProviderInstance["orchestrationAdapter"],
        textGeneration: {} as ProviderInstance["textGeneration"],
      };
      const layerInstanceRegistry = Layer.succeed(
        ProviderInstanceRegistry.ProviderInstanceRegistry,
        {
          getInstance: (requestedId) =>
            Effect.succeed(requestedId === instanceId ? instance : undefined),
          listInstances: Effect.succeed([instance]),
          listUnavailable: Effect.succeed([]),
          streamChanges: Stream.empty,
          subscribeChanges: Effect.flatMap(PubSub.unbounded<void>(), PubSub.subscribe),
        },
      );
      const scope = yield* Scope.make();
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void));
      const runtimeServices = yield* Layer.build(
        ProviderRegistry.layer.pipe(
          Layer.provide(layerUnusedMutator),
          Layer.provideMerge(layerInstanceRegistry),
          Layer.provideMerge(HubModelAliases.layer),
          Layer.provideMerge(
            ServerConfig.layerTest(process.cwd(), {
              prefix: "t3-provider-registry-hub-aliases-",
            }),
          ),
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ).pipe(Scope.provide(scope));

      yield* Effect.gen(function* () {
        const registry = yield* ProviderRegistry.ProviderRegistry;
        const aliases = yield* HubModelAliases.HubModelAliases;
        const servedBy = (providers: ReadonlyArray<ServerProvider>) =>
          providers[0]?.models.find((entry) => entry.slug === "gpt-6-sol")?.servedBy;
        const published = (expected: string | undefined) =>
          registry.streamChanges.pipe(
            Stream.filter((providers) => servedBy(providers) === expected),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );

        const marked = yield* published("gpt-6.1-sol");
        yield* aliases.set(new Map([[instanceId, { "gpt-6-sol": "gpt-6.1-sol" }]]));
        yield* Fiber.join(marked);
        assert.strictEqual(servedBy(yield* registry.getProviders), "gpt-6.1-sol");

        // The hub allows the ID again for a while: the mark goes with the alias.
        const cleared = yield* published(undefined);
        yield* aliases.set(new Map());
        yield* Fiber.join(cleared);
        assert.strictEqual(servedBy(yield* registry.getProviders), undefined);
      }).pipe(Effect.provide(runtimeServices), Effect.scoped);
    }),
  );
}
