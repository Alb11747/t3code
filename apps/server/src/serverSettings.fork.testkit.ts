import type { ForkFixtures } from "./serverSettings.test.ts";
import {
  DEFAULT_IDLE_COMPACTION_TIERS,
  globalIdleCompaction,
  storedIdleCompactionTiersOf,
  ServerSettings,
} from "@t3tools/contracts/settings";
import type { ManagedPolicyDocument } from "@t3tools/contracts/managedPolicy";
import { assert } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as ServerConfig from "./config.ts";
import * as ServerSettingsModule from "./serverSettings.ts";
const decodeStoredSettings = Schema.decodeEffect(ServerSettings);
export function runIdleCompactionSettings({
  it,
  layerServerSettings,
}: Pick<ForkFixtures, "it" | "layerServerSettings">) {
  it.effect("moves an idle compaction mode saved in the legacy switch to its own field", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fs = yield* FileSystem.FileSystem;
      const service = yield* ServerSettingsModule.ServerSettingsService;
      yield* fs.writeFileString(config.settingsPath, `{ "compactIdleThreads": "off" }`);

      const settings = yield* service.getSettings;
      // Shipped clients decode the switch as a boolean and drop the config otherwise.
      assert.strictEqual(settings.compactIdleThreads, false);
      assert.equal(settings.idleCompaction, "off");
    }).pipe(Effect.provide(layerServerSettings())),
  );

  it.effect("tells clients it reads idle compaction modes before any settings are saved", () =>
    Effect.gen(function* () {
      const service = yield* ServerSettingsModule.ServerSettingsService;
      const settings = yield* service.getSettings;
      // Fork: compacting before the cache expires is the default.
      assert.equal(settings.idleCompaction, "beforeCacheExpires");
      assert.strictEqual(settings.compactIdleThreads, true);
      assert.deepEqual(storedIdleCompactionTiersOf(settings), DEFAULT_IDLE_COMPACTION_TIERS);
      assert.deepEqual(settings.idleCompactionSettled, DEFAULT_IDLE_COMPACTION_TIERS.settled);
    }).pipe(Effect.provide(layerServerSettings())),
  );

  it.effect("saves idle compaction choices and reuse tiers apart from their defaults", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fs = yield* FileSystem.FileSystem;
      const service = yield* ServerSettingsModule.ServerSettingsService;
      const persisted = () =>
        fs
          .readFileString(config.settingsPath)
          .pipe(
            Effect.flatMap(
              Schema.decodeUnknownEffect(
                Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
              ),
            ),
          );

      yield* service.updateSettings({ idleCompaction: "onReturn" });
      assert.equal((yield* persisted()).idleCompaction, "onReturn");
      assert.equal((yield* service.getSettings).idleCompaction, "onReturn");

      yield* service.updateSettings({ idleCompactionSettled: { enabled: true } });
      // A patch changes only its own fields, and the file keeps only what differs.
      yield* service.updateSettings({ idleCompactionSettled: { minTokens: 700_000 } });
      assert.deepEqual((yield* service.getSettings).idleCompactionSettled, {
        enabled: true,
        minTokens: 700_000,
      });
      assert.deepEqual((yield* persisted()).idleCompactionSettled, {
        enabled: true,
        minTokens: 700_000,
      });
      // A null minimum returns the tier to the computed one.
      yield* service.updateSettings({ idleCompactionSettled: { minTokens: null } });
      assert.deepEqual((yield* persisted()).idleCompactionSettled, { enabled: true });

      yield* service.updateSettings({
        idleCompaction: "beforeCacheExpires",
        idleCompactionSettled: DEFAULT_IDLE_COMPACTION_TIERS.settled,
      });
      const reset = yield* persisted();
      assert.isFalse(Object.hasOwn(reset, "idleCompactionSettled"));
      assert.equal(globalIdleCompaction(yield* decodeStoredSettings(reset)), "beforeCacheExpires");
    }).pipe(Effect.provide(layerServerSettings())),
  );
}

export function runRetiredPolicy({
  it,
  layerServerSettings,
  policy,
}: Pick<ForkFixtures, "it" | "layerServerSettings"> & { policy: ManagedPolicyDocument }) {
  it.effect("ignores the retired Codex exhaustion mode in settings and policy", () =>
    Effect.gen(function* () {
      const service = yield* ServerSettingsModule.ServerSettingsService;
      const config = yield* ServerConfig.ServerConfig;
      const fs = yield* FileSystem.FileSystem;
      yield* fs.writeFileString(
        config.settingsPath,
        '{"codexExhaustionMode":"drain","defaultAutoPull":true}',
      );

      const settings = yield* service.getSettings;
      assert.isTrue(settings.defaultAutoPull);
      assert.isFalse(settings.enableAgentDeviceAccess);
      assert.notProperty(settings, "codexExhaustionMode");
      assert.deepEqual(service.managedPolicy?.lockedSettings, ["enableAgentDeviceAccess"]);
      yield* service.updateSettings({ defaultAutoPull: false });
      assert.notInclude(yield* fs.readFileString(config.settingsPath), "codexExhaustionMode");
    }).pipe(
      Effect.provide(
        layerServerSettings({
          ...policy,
          settings: { ...policy.settings, codexExhaustionMode: { value: "full", locked: true } },
        }),
      ),
    ),
  );
}
