import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as AgentSettings from "./agentSettings.fork.ts";
import { checkAgentSettingsPatch } from "./agentSettingsPolicy.fork.ts";
import {
  readProjectAutoCompactLimits,
  saveProjectAutoCompactLimits,
} from "./mcp/toolkits/project/autoCompactLimits.fork.ts";
import * as Settings from "./serverSettings.ts";

// Encoded settings as settings.json holds them; only the keys the rows touch.
const current = {
  providerInstances: {
    codex: { driver: "codex", config: { binaryPath: "codex", autoCompactLimits: {} } },
    work: { driver: "claudeAgent", config: { autoCompactLimits: { opus: 300000 } } },
  },
  projectSettingsOverrides: {
    risky: { defaultRuntimeMode: "full-access", defaultAutoPull: true },
    plain: { defaultAutoPull: true },
  },
  projectScriptOverrides: { p: null },
  defaultAutoPull: false,
};

const outcome = (patch: unknown) => {
  const { denied, invalid } = checkAgentSettingsPatch(current, patch);
  return {
    denied: denied.map(({ path }) => path.join(".")),
    invalid: invalid.map(({ path }) => path.join(".")),
  };
};

describe("agent settings policy", () => {
  it.each([
    ["an agent leaf", { defaultAutoPull: true }],
    ["a model order", { providerModelPreferences: { codex: { modelOrder: ["gpt-luna"] } } }],
    [
      "a token limit for one model",
      { providerInstances: { codex: { config: { autoCompactLimits: { "gpt-5.1": 200000 } } } } },
    ],
    [
      "removing a map that holds only agent values",
      { providerInstances: { work: { config: { autoCompactLimits: null } } } },
    ],
    // Merging into an entry keeps its other keys, so resending the user's values changes nothing.
    [
      "an entry resent with its user values unchanged",
      {
        providerInstances: {
          codex: { driver: "codex", config: { binaryPath: "codex", autoCompactLimits: { a: 1 } } },
        },
      },
    ],
    [
      "a default instance with no entry yet",
      { providerInstances: { claudeAgent: { config: { steerDelivery: "toolBoundary" } } } },
    ],
    [
      "removing a project's overrides that are all the agent's",
      { projectSettingsOverrides: { plain: null } },
    ],
  ])("allows %s", (_name, patch) => {
    expect(outcome(patch)).toEqual({ denied: [], invalid: [] });
  });

  it.each([
    [
      "a user leaf",
      { providerInstances: { codex: { config: { binaryPath: "/tmp/x" } } } },
      "providerInstances.codex.config.binaryPath",
    ],
    [
      "changing a driver",
      { providerInstances: { codex: { driver: "claudeAgent" } } },
      "providerInstances.codex.driver",
    ],
    ["deleting an instance", { providerInstances: { codex: null } }, "providerInstances.codex"],
    ["deleting every instance", { providerInstances: null }, "providerInstances"],
    [
      "replacing an instance with a non-object",
      { providerInstances: { codex: "codex" } },
      "providerInstances.codex",
    ],
    [
      "deleting a config holding a binary path",
      { providerInstances: { codex: { config: null } } },
      "providerInstances.codex.config",
    ],
    [
      "adding an instance",
      { providerInstances: { extra: { driver: "codex", config: {} } } },
      "providerInstances.extra",
    ],
    ["deleting a stored null", { projectScriptOverrides: { p: null } }, "projectScriptOverrides"],
    [
      "hiding a model",
      { providerModelPreferences: { codex: { hiddenModels: ["gpt-luna"] } } },
      "providerModelPreferences.codex.hiddenModels",
    ],
    ["re-enabling a skill the user disabled", { disabledSkills: [] }, "disabledSkills"],
    [
      "adding a usage source",
      { usageLimitSources: { extra: { label: "x" } } },
      "usageLimitSources.extra",
    ],
    [
      "a project's runtime mode",
      { projectSettingsOverrides: { plain: { defaultRuntimeMode: "full-access" } } },
      "projectSettingsOverrides.plain.defaultRuntimeMode",
    ],
    [
      "deleting a project's overrides that hold a runtime mode",
      { projectSettingsOverrides: { risky: null } },
      "projectSettingsOverrides.risky",
    ],
    ["a storage cleanup rule", { storageCleanup: { worktreeOnDelete: true } }, "storageCleanup"],
    ["moving the worktrees directory", { worktreesDirectory: "/tmp" }, "worktreesDirectory"],
    ["a secret reference", { speechModelId: { provider: "vault", reference: "speech/key" } }, ""],
  ])("denies %s", (_name, patch, path) => {
    expect(outcome(patch).denied).toEqual([path]);
  });

  it.each([
    ["at the top", '{"__proto__": {"defaultRuntimeMode": "full-access"}}', "__proto__"],
    ["inside an agent value", '{"favorites": {"__proto__": {"x": 1}}}', "favorites.__proto__"],
    [
      "as a record key",
      '{"projectSettingsOverrides": {"constructor": {"defaultAutoPull": true}}}',
      "projectSettingsOverrides.constructor",
    ],
    [
      "as a number JSON cannot hold",
      '{"sourceControlHosts": {"github": {"x": 1e400}}}',
      "sourceControlHosts.github.x",
    ],
  ])("rejects a prototype key or non-finite number %s", (_name, json, path) => {
    expect(outcome(JSON.parse(json)).invalid).toEqual([path]);
  });

  it.each([
    ["favorites", { favorites: [] }],
    ["model preferences", { providerModelPreferences: { codex: { modelOrder: ["a"] } } }],
  ])("refuses %s while clients still hold them", (key, patch) => {
    const unmigrated = { favorites: null, providerModelPreferences: null };
    expect(
      checkAgentSettingsPatch(unmigrated, patch).denied.map(({ path }) => path.join(".")),
    ).toEqual([Object.keys(patch)[0]]);
  });

  it("refuses resetting model preferences to unmigrated", () => {
    const migrated = { favorites: [], providerModelPreferences: {} };
    expect(
      checkAgentSettingsPatch(migrated, { providerModelPreferences: null }).denied.map(({ path }) =>
        path.join("."),
      ),
    ).toEqual(["providerModelPreferences"]);
  });

  it("rejects a project compaction default below the 200k floor", () => {
    expect(
      outcome({
        projectSettingsOverrides: { plain: { defaultAutoCompactLimits: { codex: 150000 } } },
      }).invalid,
    ).toEqual(["projectSettingsOverrides.plain.defaultAutoCompactLimits.codex"]);
    expect(
      outcome({
        projectSettingsOverrides: { plain: { defaultAutoCompactLimits: { codex: 200000 } } },
      }),
    ).toEqual({ denied: [], invalid: [] });
  });

  it("rejects a token limit that is not a positive whole number", () => {
    expect(
      outcome({ providerInstances: { codex: { config: { autoCompactLimits: { luna: "200k" } } } } })
        .invalid,
    ).toEqual(["providerInstances.codex.config.autoCompactLimits.luna"]);
  });
});

describe("agent settings service", () => {
  it.effect("sets a default instance's token limit on a fresh install", () =>
    Effect.gen(function* () {
      const changed = yield* AgentSettings.update({
        providerInstances: { codex: { config: { autoCompactLimits: { "gpt-luna": 200000 } } } },
      });
      expect(changed).toEqual({
        providerInstances: { codex: { config: { autoCompactLimits: { "gpt-luna": 200000 } } } },
      });
      const saved = yield* (yield* Settings.ServerSettingsService).getSettings;
      expect(saved.providerInstances[ProviderInstanceId.make("codex")]).toMatchObject({
        driver: "codex",
        config: { autoCompactLimits: { "gpt-luna": 200000 } },
      });
    }).pipe(Effect.provide(Settings.layerTest())),
  );

  it.effect(
    "merges a project's compaction defaults per provider and keeps its other overrides",
    () =>
      Effect.gen(function* () {
        const project = ProjectId.make("project:compact");
        const settings = yield* Settings.ServerSettingsService;
        yield* settings.updateSettings({
          projectSettingsOverrides: { [project]: { defaultAutoPull: true } },
        });
        yield* saveProjectAutoCompactLimits(project, { claudeAgent: 400000, codex: 300000 });
        yield* saveProjectAutoCompactLimits(project, { codex: null });
        expect(yield* readProjectAutoCompactLimits(project)).toEqual({ claudeAgent: 400000 });
        expect((yield* settings.getSettings).projectSettingsOverrides[project]).toMatchObject({
          defaultAutoPull: true,
        });
        yield* saveProjectAutoCompactLimits(project, null);
        expect(yield* readProjectAutoCompactLimits(project)).toBeUndefined();
        const entry = (yield* settings.getSettings).projectSettingsOverrides[project];
        expect(entry).toEqual({ defaultAutoPull: true });
        const error = yield* saveProjectAutoCompactLimits(project, { codex: 100000 }).pipe(
          Effect.flip,
        );
        expect(error.code).toBe("invalid_request");
      }).pipe(Effect.provide(Settings.layerTest())),
  );

  it.effect("changes nothing and tells the agent to ask the user when a key is the user's", () =>
    Effect.gen(function* () {
      const error = yield* AgentSettings.update({
        defaultAutoPull: true,
        enableAgentBrowserAccess: false,
      }).pipe(Effect.as("saved"), Effect.flip);
      expect(error.message).toContain("enableAgentBrowserAccess");
      expect(error.message).toContain("settings.json");
      const saved = yield* (yield* Settings.ServerSettingsService).getSettings;
      expect(saved.defaultAutoPull).toBe(false);
    }).pipe(Effect.provide(Settings.layerTest())),
  );

  it.effect("reads a saved secret only as stored", () =>
    Effect.gen(function* () {
      const value = yield* AgentSettings.read(["cloudSpeechCredentials"]);
      expect(value).toMatchObject({ openai: { stored: true }, xai: "" });
      expect(JSON.stringify(value)).not.toContain("sk-test-secret");
    }).pipe(
      Effect.provide(Settings.layerTest({ cloudSpeechCredentials: { openai: "sk-test-secret" } })),
    ),
  );

  it.effect("reads a provider environment variable's secret reference only as stored", () =>
    Effect.gen(function* () {
      const value = yield* AgentSettings.read(["providerInstances", "codex", "environment"]);
      expect(JSON.stringify(value)).not.toContain("op://");
      expect(value).toEqual([
        expect.objectContaining({ name: "OPENAI_API_KEY", secret: { stored: true } }),
      ]);
    }).pipe(
      Effect.provide(
        Settings.layerTest({
          providerInstances: {
            [ProviderInstanceId.make("codex")]: {
              driver: ProviderDriverKind.make("codex"),
              environment: [
                {
                  name: "OPENAI_API_KEY",
                  value: { provider: "op", reference: "op://Private/OpenAI/credential" },
                  sensitive: true,
                },
              ],
            },
          },
        }),
      ),
    ),
  );

  it.effect("reads a config this build cannot redact only as stored", () =>
    Effect.gen(function* () {
      const value = yield* AgentSettings.read([]);
      const text = JSON.stringify(value);
      expect(text).not.toContain("op://");
      expect(text).not.toContain("plain-literal");
      expect(value).toMatchObject({
        providerInstances: { future: { config: { stored: true } } },
        sourceControlHosts: { futurehost: { stored: true } },
      });
    }).pipe(
      Effect.provide(
        Settings.layerTest({
          providerInstances: {
            [ProviderInstanceId.make("future")]: {
              driver: ProviderDriverKind.make("futuredriver"),
              config: {
                apiKey: { provider: "op", reference: "op://Private/Leak/credential" },
                token: "plain-literal-token",
              },
            },
          },
          sourceControlHosts: { futurehost: { pat: "plain-literal-pat" } },
        }),
      ),
    ),
  );

  it.effect("reads a secret reference only as stored", () =>
    Effect.gen(function* () {
      const value = yield* AgentSettings.read(["cloudSpeechCredentials", "openai"]);
      expect(value).toEqual({ stored: true });
    }).pipe(
      Effect.provide(
        Settings.layerTest({
          cloudSpeechCredentials: { openai: { provider: "vault", reference: "speech/openai" } },
        }),
      ),
    ),
  );
});
