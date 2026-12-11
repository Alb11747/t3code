import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS, ProjectId, resolveFyiFlushDelayMs } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerSecretStore from "./auth/ServerSecretStore.ts";
import * as ServerConfig from "./config.ts";
import * as SqlitePersistence from "./persistence/Sqlite.ts";
import * as ManagedPolicy from "./policy/ManagedPolicy.ts";
import * as AgentSettings from "./agentSettings.fork.ts";
import * as ServerSettings from "./serverSettings.ts";

const layerServerSettings = ServerSettings.layer.pipe(
  Layer.provide(ServerSecretStore.layer),
  Layer.provideMerge(ManagedPolicy.layerTest()),
  Layer.provideMerge(Layer.fresh(SqlitePersistence.layerMemory)),
  Layer.provideMerge(
    Layer.fresh(ServerConfig.layerTest(process.cwd(), { prefix: "t3code-fyi-settings-test-" })),
  ),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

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
    assert.isTrue((yield* ServerSettings.readServerSettingsFileFailure)._tag === "None");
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
