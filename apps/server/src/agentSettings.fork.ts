// Fork: agents read and change server settings as settings.json shows them, within the policy in
// agentSettingsPolicy.fork.ts. MCP tools call these; any other server code may too.
import {
  AntigravitySettings,
  ClaudeSettings,
  CodexSettings,
  ServerSettings,
  type ServerSettingsError,
} from "@t3tools/contracts/settings";
import { isSecretReference } from "@t3tools/contracts/settingsSecretValue";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  type AgentSettingsCheck,
  DEFAULT_INSTANCE_DRIVERS,
  applyMergePatch,
  checkAgentSettingsPatch,
} from "./agentSettingsPolicy.fork.ts";
import { knownDriverLabels } from "./policy/managedProviders.ts";
import { ServerSettingsService, redactServerSettingsForClient } from "./serverSettings.ts";
import { SOURCE_CONTROL_HOST_SECRET_FIELDS } from "./sourceControl/sourceControlHostSecrets.ts";
import { SECRET_REDACTED } from "./settingsSecrets.ts";

export class AgentSettingsError extends Schema.TaggedError<AgentSettingsError>()(
  "AgentSettingsError",
  {
    reason: Schema.Literals(["denied", "invalid"]),
    detail: Schema.String,
  },
) {
  override get message(): string {
    return this.detail;
  }
}

const encodeSettings = Schema.encodeEffect(ServerSettings);
const decodeSettings = Schema.decodeUnknownEffect(ServerSettings);
const DRIVER_CONFIG_DECODERS: Readonly<
  Record<string, (config: unknown) => Effect.Effect<unknown, Schema.SchemaError>>
> = {
  codex: Schema.decodeUnknownEffect(CodexSettings),
  claudeAgent: Schema.decodeUnknownEffect(ClaudeSettings),
  antigravity: Schema.decodeUnknownEffect(AntigravitySettings),
};

const isRecord = (value: unknown): value is Readonly<Record<string, unknown>> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

const formatPath = (path: ReadonlyArray<string>) =>
  path.reduce(
    (text, key) =>
      /^[A-Za-z_$][\w$]*$/.test(key)
        ? `${text}${text === "" ? "" : "."}${key}`
        : `${text}[${JSON.stringify(key)}]`,
    "",
  );

function rejection({ denied, invalid }: AgentSettingsCheck): AgentSettingsError | undefined {
  if (denied.length > 0) {
    const byOwner = (owner: string) =>
      denied.filter((entry) => entry.owner === owner).map((entry) => formatPath(entry.path));
    const user = byOwner("user");
    const internal = byOwner("internal");
    const theme = byOwner("theme");
    const unmigrated = byOwner("unmigrated");
    const sentences = [
      user.length > 0 &&
        `Only the user may change ${user.map((path) => path || "secret references").join(", ")}. Ask the user to change it in T3 Code's Settings or in settings.json; retrying will fail the same way.`,
      internal.length > 0 && `T3 Code maintains ${internal.join(", ")} itself.`,
      theme.length > 0 && `Use \`t3_theme_set\` for ${theme.join(", ")}.`,
      unmigrated.length > 0 &&
        `${unmigrated.join(", ")} cannot change until the user opens T3 Code once so it migrates their lists.`,
      "Nothing was changed.",
    ];
    return new AgentSettingsError({
      reason: "denied",
      detail: sentences.filter((sentence) => sentence !== false).join(" "),
    });
  }
  if (invalid.length > 0) {
    return new AgentSettingsError({
      reason: "invalid",
      detail: `${invalid.map(({ path, reason }) => `${formatPath(path) || "patch"} ${reason}`).join("; ")}. Nothing was changed.`,
    });
  }
  return undefined;
}

/** The refusal `update` gives for `patch` over the encoded `current`, if any; evals replay it. */
export const agentSettingsRejection = (current: unknown, patch: unknown) =>
  rejection(checkAgentSettingsPatch(current, patch));

const invalid = (detail: string) =>
  new AgentSettingsError({ reason: "invalid", detail: `${detail} Nothing was changed.` });

/** Settings as clients see them, encoded as in settings.json, with each saved secret as `{ stored: true }`. */
const view = (settings: ServerSettings) =>
  encodeSettings(
    redactServerSettingsForClient(settings, {
      // A reference names where a secret lives; agents see only that one is stored.
      secretReferences: false,
      httpUsageLimitSources: true,
    }),
  ).pipe(
    Effect.map((encoded) => markStored(withoutUnknownConfigs(encoded))),
    Effect.orDie,
  );

// Assumes every driver the policy list knows has its secret fields in settingsSecrets.ts.
const KNOWN_DRIVERS: ReadonlySet<string> = new Set(knownDriverLabels().map(({ driver }) => driver));

/**
 * Settings redaction knows only this build's secret fields, so a config from a driver or host
 * kind it does not know (one a newer build wrote) shows only that it is stored.
 */
const withoutUnknownConfigs = (encoded: unknown): unknown => {
  if (!isRecord(encoded)) return encoded;
  const instances = isRecord(encoded.providerInstances) ? encoded.providerInstances : {};
  const hosts = isRecord(encoded.sourceControlHosts) ? encoded.sourceControlHosts : {};
  return {
    ...encoded,
    providerInstances: Object.fromEntries(
      Object.entries(instances).map(([id, instance]) => [
        id,
        isRecord(instance) &&
        instance.config !== undefined &&
        !(typeof instance.driver === "string" && KNOWN_DRIVERS.has(instance.driver))
          ? { ...instance, config: { stored: true } }
          : instance,
      ]),
    ),
    sourceControlHosts: Object.fromEntries(
      Object.entries(hosts).map(([kind, fields]) => [
        kind,
        SOURCE_CONTROL_HOST_SECRET_FIELDS.has(kind) ? fields : { stored: true },
      ]),
    ),
  };
};

const markStored = (value: unknown): unknown => {
  if (value === SECRET_REDACTED || isSecretReference(value)) return { stored: true };
  // A provider environment variable keeps its secret reference beside its value; settings
  // redaction leaves variables alone, so the reference is hidden here.
  if (isRecord(value) && typeof value.name === "string" && isRecord(value.secret)) {
    return { ...value, secret: { stored: true } };
  }
  if (Array.isArray(value)) return value.map(markStored);
  if (!isRecord(value)) return value;
  return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, markStored(entry)]));
};

/** The parts of `value` that `patch` names, so a reply shows only what was changed. */
const project = (value: unknown, patch: unknown): unknown =>
  isRecord(patch) && isRecord(value)
    ? Object.fromEntries(
        Object.keys(patch).map((key) => [
          key,
          Object.hasOwn(value, key) ? project(value[key], patch[key]) : null,
        ]),
      )
    : value;

export const read = Effect.fn("AgentSettings.read")(function* (path: ReadonlyArray<string>) {
  const settings = yield* ServerSettingsService;
  let value = yield* view(yield* settings.getSettings);
  for (const [index, key] of path.entries()) {
    if (!isRecord(value) || !Object.hasOwn(value, key)) {
      return yield* invalid(`${formatPath(path.slice(0, index + 1))} is not set.`);
    }
    value = value[key];
  }
  return value;
});

/** Applies a JSON merge patch over settings.json under the settings write lock. */
export const update = Effect.fn("AgentSettings.update")(function* (
  patch: Readonly<Record<string, unknown>>,
) {
  const settings = yield* ServerSettingsService;
  const saved = yield* settings.updateSettingsWith(
    (current): Effect.Effect<ServerSettings, AgentSettingsError | ServerSettingsError> =>
      Effect.gen(function* () {
        const encoded = yield* encodeSettings(current).pipe(Effect.orDie);
        const failure = agentSettingsRejection(encoded, patch);
        if (failure !== undefined) return yield* failure;
        const merged = applyMergePatch(encoded, patch) as Record<string, unknown>;
        yield* checkPatchedInstances(merged, patch);
        return yield* decodeSettings(merged).pipe(
          Effect.mapError((error) =>
            invalid(`The patched settings are not valid: ${error.message}.`),
          ),
        );
      }),
  );
  return project(yield* view(saved), patch);
});

/**
 * A default instance first set here gets its driver, and each patched instance's config is
 * checked against its driver's schema: settings decoding keeps configs verbatim.
 */
const checkPatchedInstances = Effect.fn("AgentSettings.checkPatchedInstances")(function* (
  merged: Record<string, unknown>,
  patch: Readonly<Record<string, unknown>>,
) {
  const patchedInstances = patch.providerInstances;
  const instances = merged.providerInstances;
  if (!isRecord(patchedInstances) || !isRecord(instances)) return;
  const next: Record<string, unknown> = { ...instances };
  for (const id of Object.keys(patchedInstances)) {
    const instance = next[id];
    if (!isRecord(instance)) continue;
    const driver =
      typeof instance.driver === "string"
        ? instance.driver
        : DEFAULT_INSTANCE_DRIVERS.has(id)
          ? id
          : undefined;
    if (driver !== undefined && instance.driver === undefined) next[id] = { ...instance, driver };
    const decode = driver === undefined ? undefined : DRIVER_CONFIG_DECODERS[driver];
    if (decode !== undefined && instance.config !== undefined) {
      yield* decode(instance.config).pipe(
        Effect.mapError((error) =>
          invalid(`providerInstances.${id}.config is not valid: ${error.message}.`),
        ),
      );
    }
  }
  merged.providerInstances = next;
});
