import { assert, describe, it } from "@effect/vitest";
import { AntigravitySettings, ClaudeSettings, CodexSettings } from "@t3tools/contracts/settings";
import {
  ProviderDriverKind,
  ProviderInstanceConfig,
  ProviderInstanceId,
} from "@t3tools/contracts/providerInstance";
import { ProviderSessionId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { AnyProviderDriver, ProviderInstance } from "@t3tools/provider-core/server/driver";
import { makeManualOnlyProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
import { providerModelsFromSettings } from "@t3tools/provider-core/server/snapshotProbe";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as AgentSettings from "../agentSettings.fork.ts";
import { AGENT_EDITABLE_DRIVERS, checkAgentSettingsPatch } from "../agentSettingsPolicy.fork.ts";
import * as ServerSettings from "../serverSettings.ts";
import { liveInstanceSettings } from "./liveInstanceSettings.fork.ts";
import { makeProviderInstanceRegistry } from "./ProviderInstanceRegistry.ts";
import { deriveProviderInstanceConfigMap } from "./ProviderInstanceRegistryHydration.ts";

const CONFIG_SCHEMAS = {
  codex: CodexSettings,
  claudeAgent: ClaudeSettings,
  antigravity: AntigravitySettings,
} as const;
type Driver = keyof typeof CONFIG_SCHEMAS;
const DRIVERS = Object.keys(CONFIG_SCHEMAS) as ReadonlyArray<Driver>;

/** A driver that counts builds and teardowns; a teardown is what ends an instance's processes. */
const countingDriver = (driver: Driver) => {
  const driverKind = ProviderDriverKind.make(driver);
  const counts = { creates: 0, closes: 0 };
  const counting: AnyProviderDriver = {
    driverKind,
    metadata: { displayName: driver },
    configSchema: CONFIG_SCHEMAS[driver] as unknown as AnyProviderDriver["configSchema"],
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
          models: providerModelsFromSettings([], input.config.customModels, {
            optionDescriptors: [],
          }),
          slashCommands: [],
          skills: [],
        };
        return {
          instanceId: input.instanceId,
          driverKind,
          continuationIdentity: {
            driverKind,
            continuationKey: `${driver}:${input.instanceId}`,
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
          orchestrationAdapter: {
            openSession: () => Effect.never,
          } as unknown as ProviderInstance["orchestrationAdapter"],
          textGeneration: {} as ProviderInstance["textGeneration"],
        } satisfies ProviderInstance;
      }),
  };
  return { driver: counting, counts };
};

const decodeClaudeSettings = Schema.decodeUnknownSync(ClaudeSettings);

const layerTest = Layer.mock(SecretResolver.SecretResolver)({});

// One edit of every instance setting an agent may change. `rebuilds` needs a reason: the
// replacement serves the picker and new sessions, and open sessions finish on the old instance.
const ENVELOPE_EDITS = { displayName: "Renamed", accentColor: "#123456" };
const CONFIG_EDITS: Readonly<Record<Driver, Readonly<Record<string, unknown>>>> = {
  codex: { customModels: ["next"], promptSuggestions: true },
  claudeAgent: {
    customModels: ["next"],
    autoCompactWindow: "300000",
    steerDelivery: "toolBoundary",
    questionMinWaitMinutes: 2,
    questionMaxWaitMinutes: 30,
    idleCompaction: "off",
  },
  antigravity: { customModels: ["next"] },
};
const rebuilds = (name: string) => name === "customModels";

/** The keys the agent settings policy lets an agent change on an instance. */
const agentEditable = (
  driver: Driver,
  keys: ReadonlyArray<string>,
  patchOf: (key: string) => object,
) =>
  keys
    .filter((key) => {
      const current = { providerInstances: { [driver]: { driver, config: {} } } };
      const patch = { providerInstances: { [driver]: patchOf(key) } };
      return checkAgentSettingsPatch(current, patch).denied.length === 0;
    })
    .toSorted();

describe("agent edits of provider settings", () => {
  it("cover every driver whose config the policy hands to agents", () => {
    assert.deepEqual([...DRIVERS].toSorted(), [...AGENT_EDITABLE_DRIVERS].toSorted());
  });

  it.each(DRIVERS)("cover every %s setting the policy hands to agents", (driver) => {
    assert.deepEqual(
      agentEditable(driver, Object.keys(CONFIG_SCHEMAS[driver].fields), (key) => ({
        config: { [key]: "changed" },
      })),
      Object.keys(CONFIG_EDITS[driver]).toSorted(),
      "Decide whether a new agent-editable setting is live (liveProviderConfig.fork.ts), then add it here",
    );
    assert.deepEqual(
      agentEditable(
        driver,
        Object.keys(ProviderInstanceConfig.fields).filter((key) => key !== "config"),
        (key) => ({ [key]: "changed" }),
      ),
      Object.keys(ENVELOPE_EDITS).toSorted(),
    );
  });

  // Incident: 2026-12-09 main coordinator settings update. An agent's t3_settings_update set the
  // Claude instance's steerDelivery to toolBoundary; the registry rebuilt the claudeAgent instance
  // and interrupted every live Claude turn, though steer delivery reads current settings.
  it.effect.each(
    DRIVERS.flatMap((driver) => [
      ...Object.entries(ENVELOPE_EDITS).map(([name, value]) => ({
        driver,
        name,
        patch: { providerInstances: { [driver]: { [name]: value } } } as Record<string, unknown>,
      })),
      ...Object.entries(CONFIG_EDITS[driver]).map(([name, value]) => ({
        driver,
        name,
        patch: { providerInstances: { [driver]: { config: { [name]: value } } } },
      })),
      {
        driver,
        name: "compactionRules",
        patch: { compactionRules: [{ match: { driver }, limits: { provider: 300_000 } }] },
      },
    ]),
  )("leave a running $driver session alone when $name changes", ({ driver, name, patch }) =>
    Effect.gen(function* () {
      const { driver: counting, counts } = countingDriver(driver);
      const instanceId = ProviderInstanceId.make(driver);
      const settings = yield* ServerSettings.ServerSettingsService;
      const savedEntry = settings.getSettings.pipe(
        Effect.map((saved) => deriveProviderInstanceConfigMap(saved)[instanceId]!),
      );
      const { registry, mutator } = yield* makeProviderInstanceRegistry({
        drivers: [counting],
        configMap: { [instanceId]: yield* savedEntry },
      });
      const instance = (yield* registry.getInstance(instanceId))!;
      const adapter = instance.orchestrationAdapter;
      const retired = yield* adapter.retired!.pipe(Effect.forkChild({ startImmediately: true }));
      yield* adapter
        .openSession({
          threadId: ThreadId.make("running"),
          providerSessionId: ProviderSessionId.make("running"),
          modelSelection: { instanceId, model: "any" },
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: null },
        })
        .pipe(Effect.scoped, Effect.forkChild({ startImmediately: true }));

      yield* AgentSettings.update(patch);
      const edited = yield* savedEntry;
      yield* mutator.reconcile({ [instanceId]: edited });
      assert.isUndefined(retired.pollUnsafe(), "the edit retired a session's instance");
      const current = (yield* registry.getInstance(instanceId))!;
      if (rebuilds(name)) {
        assert.deepEqual(counts, { creates: 2, closes: 0 });
        yield* adapter.superseded!;
        const picker = yield* current.snapshot.getSnapshot;
        assert.deepEqual(
          picker.models.map(({ slug }) => slug),
          ["next"],
        );
      } else {
        assert.deepEqual(counts, { creates: 1, closes: 0 });
        assert.strictEqual(current, instance);
      }

      // A new binary needs a new process, so this edit does end the running one.
      yield* mutator.reconcile({
        [instanceId]: { ...edited, config: { ...(edited.config as object), binaryPath: "/new" } },
      });
      yield* Fiber.join(retired);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.merge(
          layerTest,
          ServerSettings.layerTest({
            providerInstances: {
              [ProviderInstanceId.make(driver)]: {
                driver: ProviderDriverKind.make(driver),
                config: { binaryPath: "/old" },
              },
            },
          }),
        ),
      ),
    ),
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
