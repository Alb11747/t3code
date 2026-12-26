import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import { makeMcpTestBaseLayer } from "../testkit/McpToolkitSupport.ts";
import * as AgentSettings from "./agentSettings.fork.ts";
import { checkAgentSettingsPatch } from "./agentSettingsPolicy.fork.ts";
import * as ServerSecretStore from "./auth/ServerSecretStore.ts";
import * as ServerConfig from "./config.ts";
import * as McpHttpServer from "./mcp/McpHttpServer.ts";
import * as McpInvocationContext from "./mcp/McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "./mcp/McpToolAccess.testkit.ts";
import * as SettingsHandlers from "./mcp/toolkits/settings/handlers.fork.ts";
import { SettingsToolkit } from "./mcp/toolkits/settings/tools.fork.ts";
import * as ThreadCommandExecutor from "./orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagement from "./orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "./persistence/Sqlite.ts";
import * as ManagedPolicy from "./policy/ManagedPolicy.ts";
import * as Settings from "./serverSettings.ts";
import { SECRET_REDACTED } from "./settingsSecrets.ts";

// Encoded settings as settings.json holds them; only the keys the rows touch.
const current = {
  providerInstances: {
    codex: { driver: "codex", config: { binaryPath: "codex", customModels: [] } },
    work: { driver: "claudeAgent", config: { steerDelivery: "toolBoundary" } },
  },
  projectSettingsOverrides: {
    risky: { defaultRuntimeMode: "full-access", defaultAutoPull: true },
    plain: { defaultAutoPull: true },
  },
  projectScriptOverrides: { p: null },
  usageLimitSources: {
    hub: {
      kind: "cliproxy",
      url: "https://hub.test",
      managementKey: SECRET_REDACTED,
      enabled: true,
    },
    vault: {
      kind: "cliproxy",
      url: "https://vault.test",
      managementKey: { provider: "op", reference: "op://Private/Hub/key" },
      enabled: true,
    },
  },
  defaultAutoPull: false,
  codexPaused: true,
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
      "compaction rules",
      {
        compactionRules: [
          { match: { model: "gpt-5.1", threadType: "owner" }, limits: { autoCompact: 200000 } },
          { match: {}, limits: { reminder: 90000, provider: "off" } },
        ],
      },
    ],
    ["the default compaction rules again", { compactionRules: null }],
    [
      "removing a config that holds only agent values",
      { providerInstances: { work: { config: null } } },
    ],
    // Merging into an entry keeps its other keys, so resending the user's values changes nothing.
    [
      "an entry resent with its user values unchanged",
      {
        providerInstances: {
          codex: { driver: "codex", config: { binaryPath: "codex", customModels: ["a"] } },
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
    ["the work hook", { agentWorkHook: "/home/user/hook.mjs" }],
    ["a thread alias", { threadAliases: { "@coordinator": "thread-1" } }],
    [
      "adding a usage source",
      {
        usageLimitSources: {
          extra: { kind: "http", url: "https://quota.test", managementKey: "key" },
        },
      },
    ],
    [
      "changing every field of a usage source",
      {
        usageLimitSources: {
          hub: {
            kind: "http",
            label: "Hub",
            url: "https://other.test",
            managementKey: "new-key",
            enabled: false,
          },
        },
      },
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
    ["removing a usage source", { usageLimitSources: { hub: null } }, "usageLimitSources.hub"],
    ["removing every usage source", { usageLimitSources: null }, "usageLimitSources"],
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
    ["the Codex credit block", { codexCreditBlockDisabled: true }, "codexCreditBlockDisabled"],
    ["resuming Codex", { codexPaused: false }, "codexPaused"],
    ["plan usage only", { codexPlanUsageOnly: false }, "codexPlanUsageOnly"],
    ["allowing Codex credits", { agentsCanAllowCodexCredits: true }, "agentsCanAllowCodexCredits"],
    ["redeeming resets", { agentsCanRedeemResetCredits: true }, "agentsCanRedeemResetCredits"],
    ["Simlock hosts' addresses", { simlockDeviceHosts: [{ id: "x" }] }, "simlockDeviceHosts"],
    ["a storage cleanup rule", { storageCleanup: { worktreeOnDelete: true } }, "storageCleanup"],
    ["moving the worktrees directory", { worktreesDirectory: "/tmp" }, "worktreesDirectory"],
    ["a secret reference", { speechModelId: { provider: "vault", reference: "speech/key" } }, ""],
    [
      "a usage source's key read from a secret provider",
      {
        usageLimitSources: { hub: { managementKey: { provider: "op", reference: "op://a/b/c" } } },
      },
      "",
    ],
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

  it("rejects part of a secret reference merged into a usage source's saved one", () => {
    const patch = { usageLimitSources: { vault: { managementKey: { reference: "op://a/b/c" } } } };
    expect(outcome(patch).invalid).toEqual(["usageLimitSources.vault.managementKey"]);
  });

  // Deleting a source from settings.json by hand leaves its key in the secret store.
  it.each([SECRET_REDACTED, ` ${SECRET_REDACTED} `])(
    "rejects the marker of a saved key %j for a new usage source",
    (managementKey) => {
      const hub = { kind: "http", url: "https://other.test", managementKey };
      expect(outcome({ usageLimitSources: { deleted: hub } }).invalid).toEqual([
        "usageLimitSources.deleted.managementKey",
      ]);
    },
  );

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

  it("lets an agent keep copies of deleted tool calls but not stop keeping them", () => {
    const refused = (saved: boolean, value: boolean | null) =>
      checkAgentSettingsPatch({ keepDeletedToolCalls: saved }, { keepDeletedToolCalls: value })
        .invalid.length;
    expect(refused(false, true)).toBe(0);
    expect(refused(true, false)).toBe(1);
    expect(refused(true, null)).toBe(1);
  });

  it.each([
    ["below the 200k floor", { match: {}, limits: { provider: 150000 } }],
    ["with a match field nothing reads", { match: { branch: "main" }, limits: {} }],
    ["with a limit that is not a token count", { match: {}, limits: { reminder: "200k" } }],
  ])("rejects a compaction rule %s", (_name, rule) => {
    expect(outcome({ compactionRules: [rule] }).invalid).toEqual(["compactionRules"]);
  });

  it("keeps a saved compaction rule below the 200k floor, and refuses a new or changed one", () => {
    const low = { match: { model: "opus" }, limits: { provider: 150000 } };
    const invalid = (rules: ReadonlyArray<unknown>) =>
      checkAgentSettingsPatch({ compactionRules: [low] }, { compactionRules: rules }).invalid;
    const added = { match: { threadType: "owner" }, limits: { autoCompact: 300000 } };
    expect(invalid([low, added])).toEqual([]);
    expect(invalid([{ ...low, limits: { provider: 160000 } }, added])).toHaveLength(1);
    expect(invalid([low, { match: {}, limits: { autoCompact: 150000 } }])).toHaveLength(1);
  });
});

const layerSavedSecrets = Settings.layer.pipe(
  Layer.provide(ServerSecretStore.layer),
  Layer.provide(ManagedPolicy.layerTest()),
  Layer.provide(Layer.fresh(SqlitePersistence.layerMemory)),
  Layer.provideMerge(
    Layer.fresh(ServerConfig.layerTest(process.cwd(), { prefix: "t3code-agent-settings-test-" })),
  ),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

/** The settings tools as registered, for calling threads that run in `runtimeMode`. */
const layerSettingsTool = (runtimeMode: RuntimeMode) => {
  const layerBase = Layer.merge(makeMcpTestBaseLayer(), ThreadCommandExecutor.layer);
  const layerThreads = Layer.effect(
    ThreadManagement.ThreadManagementService,
    Effect.map(ThreadManagement.ThreadManagementService, (real) =>
      ThreadManagement.ThreadManagementService.of({
        ...real,
        getThreadShell: (id) => Effect.succeed(liveThreadShell(id, { runtimeMode })),
        getProjectThreadRecords: ({ threadId }) =>
          Effect.succeed(idleThreadProjection(liveThreadShell(threadId, { runtimeMode }))),
      }),
    ),
  );
  return McpHttpServer.toolkitRegistration(SettingsToolkit, SettingsHandlers.layer).pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    // Merged, because a call reads its services from the test's own context first.
    Layer.provideMerge(layerThreads),
    Layer.provideMerge(layerBase),
  );
};

describe("t3_settings_update access", () => {
  const thread = {
    threadId: ThreadId.make("settings-thread"),
    providerSessionId: "settings-session",
    providerInstanceId: ProviderInstanceId.make("codex"),
  };
  const outside = { sessionId: "outside", label: "Outside", access: "full-access" as const };
  const mcpClient = McpSchema.McpServerClient.of({
    clientId: 1,
    protocolVersion: "2025-06-18",
    clientCapabilities: {},
    clientInfo: { name: "settings", version: "1" },
    initializePayload: {
      protocolVersion: "2025-06-18",
      capabilities: {},
      clientInfo: { name: "settings", version: "1" },
    },
    getClient: Effect.die("unused"),
  });
  const source = { kind: "cliproxy", url: "https://hub.test", managementKey: "key" };

  it.effect.each([
    { caller: "a full-access thread", patch: { agentWorkHook: "/hook.mjs" }, saved: true },
    { caller: "a full-access thread", patch: { usageLimitSources: { a: source } }, saved: true },
    { caller: "a supervised thread", patch: { agentWorkHook: "/hook.mjs" }, saved: false },
    { caller: "a supervised thread", patch: { usageLimitSources: { a: source } }, saved: false },
    { caller: "an outside client", patch: { agentWorkHook: "/hook.mjs" }, saved: false },
    { caller: "an outside client", patch: { usageLimitSources: { a: source } }, saved: false },
    { caller: "an outside client", patch: { defaultAutoPull: true }, saved: true },
  ])("$caller sending $patch saves it: $saved", ({ caller, patch, saved }) => {
    const runtimeMode = caller === "a supervised thread" ? "approval-required" : "full-access";
    return Effect.gen(function* () {
      const settings = yield* Settings.ServerSettingsService;
      const before = yield* settings.getSettings;
      const server = yield* McpServer.McpServer;
      const result = yield* server
        .callTool({ name: "t3_settings_update", arguments: { patch } })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, {
            environmentId: EnvironmentId.make("env-local"),
            requestNamespace: "settings-session",
            issuedAt: 0,
            capabilities: new Set(["orchestration"] as const),
            ...(caller === "an outside client"
              ? { thread: undefined, client: outside }
              : { thread, client: undefined }),
          }),
          Effect.provideService(McpSchema.McpServerClient, mcpClient),
        );
      expect(JSON.stringify(result.content)).toContain(
        saved
          ? "changed"
          : caller === "an outside client"
            ? "Changing agentWorkHook or usageLimitSources"
            : "needs a live full-access/default calling thread",
      );
      expect((yield* settings.getSettings) !== before).toBe(saved);
    }).pipe(Effect.provide(layerSettingsTool(runtimeMode)));
  });
});

describe("agent settings service", () => {
  it.effect("sets and clears the work hook", () =>
    Effect.gen(function* () {
      const settings = yield* Settings.ServerSettingsService;
      for (const agentWorkHook of ["/home/user/hook.mjs", ""]) {
        expect(yield* AgentSettings.update({ agentWorkHook })).toEqual({ agentWorkHook });
        expect((yield* settings.getSettings).agentWorkHook).toBe(agentWorkHook);
      }
    }).pipe(Effect.provide(Settings.layerTest())),
  );

  it.effect("never shows a usage source's saved key or sends it to a new address", () =>
    Effect.gen(function* () {
      const id = UsageLimitSourceId.make("hub");
      const settings = yield* Settings.ServerSettingsService;
      const source = Effect.map(settings.getSettings, (saved) => saved.usageLimitSources[id]);
      const update = (hub: Readonly<Record<string, unknown>>) =>
        AgentSettings.update({ usageLimitSources: { hub } });

      const added = yield* update({
        kind: "cliproxy",
        url: "https://hub.test",
        managementKey: "saved-key",
      });
      expect(added).toMatchObject({
        usageLimitSources: { hub: { managementKey: { stored: true } } },
      });
      expect(JSON.stringify(yield* AgentSettings.read([]))).not.toContain("saved-key");

      yield* update({ label: "Hub" });
      expect(yield* source).toMatchObject({ label: "Hub", managementKey: "saved-key" });

      // Resending the marker where it is already saved changes nothing, so it is not refused.
      for (const patch of [
        { url: "https://other.test" },
        { url: "https://third.test", managementKey: SECRET_REDACTED },
      ]) {
        yield* update({ url: "https://hub.test", managementKey: "saved-key" });
        yield* update(patch);
        expect(yield* source).toMatchObject({ url: patch.url, managementKey: "" });
      }

      yield* update({ url: "https://last.test", managementKey: "new-key" });
      expect(yield* source).toMatchObject({ managementKey: "new-key" });
    }).pipe(Effect.provide(layerSavedSecrets)),
  );

  it.effect("sets a default instance's option on a fresh install", () =>
    Effect.gen(function* () {
      const patch = {
        providerInstances: { claudeAgent: { config: { autoCompactWindow: "300000" } } },
      };
      expect(yield* AgentSettings.update(patch)).toEqual(patch);
      const saved = yield* (yield* Settings.ServerSettingsService).getSettings;
      expect(saved.providerInstances[ProviderInstanceId.make("claudeAgent")]).toMatchObject({
        driver: "claudeAgent",
        config: { autoCompactWindow: "300000" },
      });
    }).pipe(Effect.provide(Settings.layerTest())),
  );

  it.effect("saves compaction rules and refuses the old limits' names", () =>
    Effect.gen(function* () {
      const compactionRules = [
        { match: { projectId: "project:compact", driver: "codex" }, limits: { reminder: 300000 } },
      ];
      yield* AgentSettings.update({ compactionRules });
      const saved = yield* (yield* Settings.ServerSettingsService).getSettings;
      expect(saved.compactionRules).toEqual(compactionRules);
      for (const patch of [
        { defaultAutoCompactLimits: { codex: 300000 } },
        { providerInstances: { codex: { config: { autoCompactLimits: { luna: 300000 } } } } },
      ]) {
        const error = yield* AgentSettings.update(patch).pipe(Effect.as("saved"), Effect.flip);
        expect(error._tag).toBe("AgentSettingsError");
      }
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
