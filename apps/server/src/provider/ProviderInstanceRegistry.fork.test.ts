import { assert, describe, it } from "@effect/vitest";
import {
  ClaudeSettings,
  ProviderDriverKind,
  type ProviderInstanceConfig,
  ProviderInstanceId,
  type ServerProvider,
} from "@t3tools/contracts";
import type { AnyProviderDriver, ProviderInstance } from "@t3tools/provider-core/server/driver";
import { makeManualOnlyProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { liveInstanceSettings } from "./liveInstanceSettings.fork.ts";
import { makeProviderInstanceRegistry } from "./ProviderInstanceRegistry.ts";

/** A driver that records every build and teardown; a teardown is what ends an instance's turns. */
const countingDriver = (driverKind: ProviderDriverKind) => {
  const counts = { creates: 0, closes: 0 };
  const driver: AnyProviderDriver = {
    driverKind,
    metadata: { displayName: driverKind },
    configSchema: Schema.Unknown,
    defaultConfig: () => ({}),
    create: (input) =>
      Effect.gen(function* () {
        counts.creates++;
        yield* Effect.addFinalizer(() => Effect.sync(() => counts.closes++));
        const snapshot: ServerProvider = {
          instanceId: input.instanceId,
          driver: driverKind,
          status: "ready",
          enabled: true,
          installed: true,
          auth: { status: "authenticated" },
          checkedAt: "2026-12-09T00:00:00.000Z",
          version: "1.0.0",
          models: [],
          slashCommands: [],
          skills: [],
        };
        return {
          instanceId: input.instanceId,
          driverKind,
          continuationIdentity: {
            driverKind,
            continuationKey: `${driverKind}:${input.instanceId}`,
          },
          displayName: undefined,
          enabled: input.enabled,
          snapshot: {
            resolveMaintenance: () =>
              Effect.succeed(
                makeManualOnlyProviderMaintenanceCapabilities({
                  provider: driverKind,
                  packageName: null,
                }),
              ),
            getSnapshot: Effect.succeed(snapshot),
            refresh: Effect.succeed(snapshot),
            streamChanges: Stream.empty,
            applyUsageLimits: () => Effect.void,
          },
          orchestrationAdapter: {} as ProviderInstance["orchestrationAdapter"],
          textGeneration: {} as ProviderInstance["textGeneration"],
        } satisfies ProviderInstance;
      }),
  };
  return { driver, counts };
};

const decodeClaudeSettings = Schema.decodeUnknownSync(ClaudeSettings);

const layerTest = Layer.mock(SecretResolver.SecretResolver)({});

describe("ProviderInstanceRegistry live-read config keys", () => {
  // Incident: 2026-12-09 main coordinator settings update. An agent's t3_settings_update set the
  // Claude instance's steerDelivery to toolBoundary; the registry rebuilt the claudeAgent instance
  // and interrupted every live Claude turn, though steer delivery reads current settings.
  it.effect.each([
    { driver: "claudeAgent", name: "steerDelivery", change: { steerDelivery: "toolBoundary" } },
    { driver: "claudeAgent", name: "idleCompaction", change: { idleCompaction: "off" } },
    {
      driver: "claudeAgent",
      name: "autoCompactLimits",
      change: { autoCompactLimits: { "claude-opus-5-5": 500_000 } },
    },
    {
      driver: "claudeAgent",
      name: "question waits",
      change: { questionMinWaitMinutes: 2, questionMaxWaitMinutes: 30 },
    },
    {
      driver: "claudeAgent",
      name: "autoCompactWindow",
      change: { autoCompactWindow: "300000" },
    },
    { driver: "codex", name: "promptSuggestions", change: { promptSuggestions: true } },
    {
      driver: "codex",
      name: "autoCompactLimits",
      change: { autoCompactLimits: { "gpt-sol": 200_000 } },
    },
  ])("keeps a $driver instance and its turns running when $name changes", ({ driver, change }) =>
    Effect.gen(function* () {
      const driverKind = ProviderDriverKind.make(driver);
      const { driver: counting, counts } = countingDriver(driverKind);
      const instanceId = ProviderInstanceId.make(driver);
      const entry: ProviderInstanceConfig = { driver: driverKind, config: { launchArgs: "--x" } };
      const { registry, mutator } = yield* makeProviderInstanceRegistry({
        drivers: [counting],
        configMap: { [instanceId]: entry },
      });
      const instance = yield* registry.getInstance(instanceId);

      yield* mutator.reconcile({
        [instanceId]: { ...entry, config: { launchArgs: "--x", ...change } },
      });
      assert.deepEqual(counts, { creates: 1, closes: 0 });
      assert.strictEqual(yield* registry.getInstance(instanceId), instance);

      // A key the adapter captures when it is built still rebuilds the instance.
      yield* mutator.reconcile({
        [instanceId]: { ...entry, config: { launchArgs: "--x", ...change, customModels: ["m"] } },
      });
      assert.deepEqual(counts, { creates: 2, closes: 1 });
    }).pipe(Effect.scoped, Effect.provide(layerTest)),
  );
});

describe("liveInstanceSettings", () => {
  it.effect("reads an instance's saved config, its defaults, or the built config", () =>
    Effect.gen(function* () {
      const built = decodeClaudeSettings({ questionMinWaitMinutes: 9 });
      const read = (providerInstances: Record<string, ProviderInstanceConfig> | "unreadable") =>
        liveInstanceSettings(
          {
            getSettings:
              providerInstances === "unreadable"
                ? Effect.fail("unreadable")
                : Effect.succeed({ providerInstances }),
          },
          ClaudeSettings,
          "claudeAgent",
          built,
        ).pipe(Effect.map((settings) => settings.questionMinWaitMinutes));
      const claudeAgent = ProviderDriverKind.make("claudeAgent");
      assert.strictEqual(
        yield* read({
          claudeAgent: { driver: claudeAgent, config: { questionMinWaitMinutes: 3 } },
        }),
        3,
      );
      const defaults = decodeClaudeSettings({}).questionMinWaitMinutes;
      assert.strictEqual(yield* read({}), defaults, "Saved settings drop default values");
      assert.strictEqual(yield* read({ claudeAgent: { driver: claudeAgent } }), defaults);
      assert.strictEqual(yield* read("unreadable"), 9);
      assert.strictEqual(
        yield* read({
          claudeAgent: { driver: claudeAgent, config: { questionMinWaitMinutes: -1 } },
        }),
        9,
        "An invalid saved config keeps the built one",
      );
    }),
  );
});
