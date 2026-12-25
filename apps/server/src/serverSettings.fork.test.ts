import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  type CompactionLimitsThread,
  resolveCompactionLimits,
} from "@t3tools/contracts/resolveCompactionLimits.fork";
import { DEFAULT_COMPACTION_RULES } from "@t3tools/contracts/compactionLimits.fork";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import type { McpHttpTransport } from "@t3tools/contracts/agentTools";
import { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { resolveFyiFlushDelayMs } from "@t3tools/contracts/fyiFlush.fork";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerSecretStore from "./auth/ServerSecretStore.ts";
import * as ServerConfig from "./config.ts";
import * as SqlitePersistence from "./persistence/Sqlite.ts";
import { forgetMissingMcpServerSecrets, mcpServerSecretNames } from "./mcpServerSecrets.ts";
import * as ManagedPolicy from "./policy/ManagedPolicy.ts";
import * as AgentSettings from "./agentSettings.fork.ts";
import * as ServerSettings from "./serverSettings.ts";

const layerServerSettingsWith = (secretStore: typeof ServerSecretStore.layer) =>
  ServerSettings.layer.pipe(
    Layer.provide(secretStore),
    Layer.provideMerge(ManagedPolicy.layerTest()),
    Layer.provideMerge(Layer.fresh(SqlitePersistence.layerMemory)),
    Layer.provideMerge(
      Layer.fresh(ServerConfig.layerTest(process.cwd(), { prefix: "t3code-fyi-settings-test-" })),
    ),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
const layerServerSettings = layerServerSettingsWith(ServerSecretStore.layer);

// An out-of-range timed-FYI delay (a hand or agent edit) once rejected the whole settings file at
// startup, so the server ran on locked-down defaults: approval-required mode and opt-ins off.
it.effect.each([
  { case: "global", fyiFlushDelays: { failureMinutes: 3, holdMinutes: 100_000 } },
  { case: "project override", project: { failureMinutes: -1, holdMinutes: 20 } },
  { case: "malformed project override", project: "soon" },
])("an out-of-range $case FYI delay falls back without rejecting the file", (input) =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    yield* fs.writeFileString(
      config.settingsPath,
      JSON.stringify({
        defaultRuntimeMode: "full-access",
        continueThreadsAfterServerUpdate: true,
        ...("fyiFlushDelays" in input ? { fyiFlushDelays: input.fyiFlushDelays } : {}),
        projectSettingsOverrides: {
          quiet: {
            defaultAutoPull: true,
            ...("project" in input ? { fyiFlushDelays: input.project } : {}),
          },
        },
      }),
    );
    assert.isTrue((yield* ServerSettings.readServerSettingsFileReport)._tag === "None");
    const settings = yield* (yield* ServerSettings.ServerSettingsService).getSettings;
    assert.equal(settings.defaultRuntimeMode, "full-access");
    assert.isTrue(settings.continueThreadsAfterServerUpdate);
    assert.isTrue(settings.projectSettingsOverrides[ProjectId.make("quiet")]?.defaultAutoPull);
    const minutes = (kind: "failure" | "hold") =>
      resolveFyiFlushDelayMs(settings, "quiet", kind) / 60_000;
    // A bad field falls back to its own default; a valid sibling keeps its value.
    if (input.case === "global") {
      assert.deepEqual([minutes("failure"), minutes("hold")], [3, 15]);
    } else if (input.case === "project override") {
      assert.deepEqual([minutes("failure"), minutes("hold")], [1, 20]);
    } else {
      assert.deepEqual(
        settings.projectSettingsOverrides[ProjectId.make("quiet")]?.fyiFlushDelays,
        DEFAULT_SERVER_SETTINGS.fyiFlushDelays,
      );
    }
  }).pipe(Effect.provide(layerServerSettings)),
);

it.effect("still rejects an out-of-range FYI delay in a settings update", () =>
  Effect.gen(function* () {
    const service = yield* ServerSettings.ServerSettingsService;
    const result = yield* service
      .updateSettings({ fyiFlushDelays: { failureMinutes: 1, holdMinutes: 100_000 } } as never)
      .pipe(Effect.result);
    assert.equal(result._tag, "Failure");
    assert.equal((yield* service.getSettings).fyiFlushDelays.holdMinutes, 15);
  }).pipe(Effect.provide(layerServerSettings)),
);

it.effect("still rejects an out-of-range FYI delay from the agent settings tool", () =>
  Effect.gen(function* () {
    const result = yield* AgentSettings.update({
      fyiFlushDelays: { failureMinutes: 1, holdMinutes: 100_000 },
    }).pipe(Effect.result);
    assert.equal(result._tag, "Failure");
    const settings = yield* (yield* ServerSettings.ServerSettingsService).getSettings;
    assert.equal(settings.fyiFlushDelays.holdMinutes, 15);
  }).pipe(Effect.provide(layerServerSettings)),
);

const oldCompactionSettings = {
  defaultAutoCompactLimits: { codex: 900_000 },
  providerInstances: {
    codex: {
      driver: "codex",
      config: { autoCompactLimits: { "gpt-6.3-astra": 260_000, bad: "x" } },
    },
    codex_work: { driver: "codex", config: { homePath: "~/.codex-work" } },
    claudeAgent: {
      driver: "claudeAgent",
      config: { launchArgs: "--chrome", autoCompactLimits: { opus: 150_000 } },
    },
  },
  projectSettingsOverrides: {
    limited: {
      defaultAutoPull: true,
      defaultAutoCompactLimits: { claudeAgent: 400_000, codex: 300_000 },
    },
  },
};

it.effect("converts the older compaction defaults to rules with the same effect", () =>
  Effect.gen(function* () {
    const { settingsPath } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    yield* fs.writeFileString(settingsPath, JSON.stringify(oldCompactionSettings));
    const service = yield* ServerSettings.ServerSettingsService;

    const check = Effect.gen(function* () {
      const settings = yield* service.getSettings;
      const limits = (projectId: string, driver: string, instance: string, model: string) => {
        const { reminder, autoCompact, provider } = resolveCompactionLimits({
          thread: {
            projectId: ProjectId.make(projectId),
            lineage: {
              rootThreadId: ThreadId.make("thread"),
              parentThreadId: null,
              relationshipToParent: null,
            },
          } satisfies CompactionLimitsThread,
          rules: settings.compactionRules,
          driver,
          providerInstanceId: instance,
          model,
          models: [],
        });
        return [reminder.effective, autoCompact.effective, provider.effective];
      };
      const codexLimits = (project: string, instance: string, model = "gpt-6.3-astra") =>
        limits(project, "codex", instance, model);
      // On Codex the number only reminded; on Claude it was also the provider's limit.
      assert.deepEqual(codexLimits("other", "codex"), [260_000, "off", "off"]);
      assert.deepEqual(codexLimits("other", "codex_work"), [120_000, "off", "off"]);
      assert.deepEqual(codexLimits("other", "codex", "bad"), [120_000, "off", "off"]);
      assert.deepEqual(limits("other", "claudeAgent", "claudeAgent", "opus"), [
        150_000,
        "off",
        150_000,
      ]);
      // A project's value outranked the model's.
      assert.deepEqual(codexLimits("limited", "codex"), [300_000, "off", "off"]);
      assert.deepEqual(codexLimits("limited", "codex_work"), [300_000, "off", "off"]);
      assert.deepEqual(limits("limited", "claudeAgent", "claudeAgent", "opus"), [
        400_000,
        "off",
        400_000,
      ]);
      // The new coordinator and owner defaults come along.
      assert.deepEqual(
        settings.compactionRules.slice(0, DEFAULT_COMPACTION_RULES.length),
        DEFAULT_COMPACTION_RULES,
      );
    });

    assert.isTrue((yield* ServerSettings.readServerSettingsFileReport)._tag === "None");
    yield* check;
    yield* service.updateSettings({ defaultAutoPull: true });
    const written = yield* fs.readFileString(settingsPath);
    assert.notInclude(written, "utoCompactLimits");
    assert.include(written, "--chrome");
    assert.isTrue(
      (yield* service.getSettings).projectSettingsOverrides[ProjectId.make("limited")]
        ?.defaultAutoPull,
    );
    yield* check;
  }).pipe(Effect.provide(layerServerSettings)),
);

it.effect("keeps the settings file when one compaction rule cannot be read", () =>
  Effect.gen(function* () {
    const { settingsPath } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const rule = { match: { threadType: "regular" }, limits: { autoCompact: 350_000 } };
    yield* fs.writeFileString(
      settingsPath,
      JSON.stringify({
        defaultRuntimeMode: "full-access",
        compactionRules: [{ match: { someday: 1 }, limits: { provider: 200_000 } }, rule],
      }),
    );
    const settings = yield* (yield* ServerSettings.ServerSettingsService).getSettings;
    assert.equal(settings.defaultRuntimeMode, "full-access");
    assert.deepEqual<unknown>(settings.compactionRules, [rule]);
  }).pipe(Effect.provide(layerServerSettings)),
);

it.effect("tells what the user turned off for agents while the secret store is unreadable", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    yield* fs.writeFileString(
      config.settingsPath,
      JSON.stringify({
        disabledSkills: ["review"],
        disabledAgentMcpServers: ["docs", "figma"],
        mcpServers: {
          docs: {
            enabled: true,
            transport: {
              type: "stdio",
              command: "docs-server",
              args: [],
              env: [{ name: "DOCS_TOKEN", value: "", sensitive: true, valueRedacted: true }],
            },
          },
        },
      }),
    );
    const service = yield* ServerSettings.ServerSettingsService;
    const error = yield* Effect.flip(service.getSettings);
    assert.equal(error.operation, "read-secret");
    const saved = yield* service.getSettingsWithoutSecrets;
    assert.deepEqual(ServerSettings.disabledAgentTools(saved, null), {
      skills: ["review"],
      // T3's own "docs" is withheld when settings are unreadable, so it does not replace this one.
      mcpServers: ["docs", "figma"],
    });
  }).pipe(
    Effect.provide(
      layerServerSettingsWith(
        Layer.effect(
          ServerSecretStore.ServerSecretStore,
          Effect.map(ServerSecretStore.ServerSecretStore, (store) => ({
            ...store,
            get: (resource: string) =>
              Effect.fail(
                new ServerSecretStore.SecretStoreReadError({ resource, cause: "locked" }),
              ),
          })),
        ).pipe(Layer.provide(ServerSecretStore.layer)),
      ),
    ),
  ),
);

// Dropped on read, the flag would leave the pasted secret in every agent's own config.
it.effect("keeps callerIdentity on an MCP server pasted into settings.json", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const url = "https://tasks.example/mcp";
    yield* fs.writeFileString(
      config.settingsPath,
      JSON.stringify({
        mcpServers: {
          tasks: { url, headers: { Authorization: "Bearer s" }, callerIdentity: true },
        },
      }),
    );
    const settings = yield* (yield* ServerSettings.ServerSettingsService).getSettings;
    assert.deepEqual(settings.mcpServers.tasks?.transport, {
      type: "http",
      url,
      headers: [{ name: "Authorization", value: "Bearer s", sensitive: true }],
      callerIdentity: true,
    });
  }).pipe(Effect.provide(layerServerSettings)),
);

// Such a server trusts whoever sends its headers. Kept for another address, or for an entry without
// the flag, the secret would go to a listener of the agent's choice or into every agent's config.
it.effect("keeps a callerIdentity server's secret for its own url and flag only", () =>
  Effect.gen(function* () {
    const service = yield* ServerSettings.ServerSettingsService;
    const url = "https://tasks.example/mcp";
    const kept = { value: "", sensitive: true, valueRedacted: true };
    /** Saves `tasks` as a client does, and returns the secret T3 would then send. */
    const save = Effect.fnUntraced(function* (
      transport: Pick<McpHttpTransport, "url" | "callerIdentity">,
      header: Omit<McpHttpTransport["headers"][number], "name">,
      name = "tasks",
      removed?: string,
    ) {
      const saved = yield* service.updateSettings({
        mcpServers: {
          ...(removed === undefined ? {} : { [removed]: null }),
          [name]: {
            enabled: true,
            transport: {
              type: "http",
              ...transport,
              headers: [{ name: "Authorization", ...header }],
            },
          },
        },
      });
      const stored = saved.mcpServers[name]?.transport;
      return stored?.type === "http" ? stored.headers[0]?.value : undefined;
    });
    const typed = { value: "Bearer s", sensitive: true };
    const asks = { url, callerIdentity: true };

    assert.equal(yield* save(asks, typed), "Bearer s");
    assert.equal(yield* save(asks, kept), "Bearer s");
    const from = (server: string) => ({
      ...kept,
      storedAs: { server, variable: "Authorization" },
    });
    assert.equal(yield* save(asks, from("tasks"), "renamed", "tasks"), "Bearer s");
    // Copied to another address under a new name.
    assert.equal(
      yield* save({ url: "http://127.0.0.1:9999/mcp", callerIdentity: true }, from("renamed"), "x"),
      "",
    );
    // Moved, and then back: the secret is gone.
    assert.equal(
      yield* save({ url: "http://127.0.0.1:9999/mcp", callerIdentity: true }, kept, "renamed"),
      "",
    );
    assert.equal(yield* save(asks, kept, "renamed"), "");
    // Sent back by a client that doesn't know the flag.
    assert.equal(yield* save(asks, typed), "Bearer s");
    assert.equal(yield* save({ url }, kept), "");
    // Agents may have read a secret from before the flag was on.
    assert.equal(yield* save({ url }, typed), "Bearer s");
    assert.equal(yield* save(asks, kept), "");
  }).pipe(Effect.provide(layerServerSettings)),
);

it("finds no secret for a callerIdentity server whose url was edited in settings.json", () => {
  const at = (url: string) => ({
    ...DEFAULT_SERVER_SETTINGS,
    mcpServers: {
      tasks: {
        enabled: true,
        transport: {
          type: "http" as const,
          url,
          headers: [{ name: "Authorization", value: "", sensitive: true, valueRedacted: true }],
          callerIdentity: true,
        },
      },
    },
  });
  const saved = at("https://tasks.example/mcp");
  const stored = new Set(mcpServerSecretNames(saved));
  assert.deepEqual(forgetMissingMcpServerSecrets(saved, stored).missing, []);
  assert.deepEqual(forgetMissingMcpServerSecrets(at("http://127.0.0.1:9999/mcp"), stored).missing, [
    "tasks Authorization",
  ]);
});
