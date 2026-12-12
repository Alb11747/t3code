import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { PositiveInt } from "./baseSchemas.ts";

/** Fork: threads other than coordinators must not compact below this many tokens. */
export const MIN_PROJECT_AUTO_COMPACT_LIMIT = 200_000;

export const ProjectAutoCompactLimit = Schema.Int.check(
  Schema.isGreaterThanOrEqualTo(MIN_PROJECT_AUTO_COMPACT_LIMIT),
);

/**
 * Fork: a project's default auto-compaction limit per provider driver (`claudeAgent`, `codex`),
 * used by threads that set none. Only the project override counts; the environment-wide copy the
 * scoped-settings machinery creates is ignored, so it never outranks an instance's per-model map.
 */
export const DefaultAutoCompactLimits = Schema.Record(Schema.String, ProjectAutoCompactLimit);
export type DefaultAutoCompactLimits = typeof DefaultAutoCompactLimits.Type;

export const DefaultAutoCompactLimitsSetting = DefaultAutoCompactLimits.pipe(
  Schema.withDecodingDefault(Effect.succeed({})),
);

/** Order: the thread's own limit, then this, then the instance's per-model map, then the provider. */
export function resolveProjectAutoCompactLimit(
  settings: {
    readonly projectSettingsOverrides: Readonly<
      Record<
        string,
        { readonly defaultAutoCompactLimits?: DefaultAutoCompactLimits | undefined } | undefined
      >
    >;
  },
  projectId: string,
  driverKind: string,
): number | undefined {
  const limits = settings.projectSettingsOverrides[projectId]?.defaultAutoCompactLimits;
  return limits !== undefined && Object.hasOwn(limits, driverKind) ? limits[driverKind] : undefined;
}

/**
 * Fork: one entry of an instance's per-model `autoCompactLimits` map. Each entry is checked here,
 * so one bad value is ignored instead of failing the whole instance config.
 */
export function modelAutoCompactLimit(
  modelDefaults: object,
  modelKeys: ReadonlyArray<string>,
): number | undefined {
  for (const key of modelKeys) {
    if (!Object.hasOwn(modelDefaults, key)) continue;
    const limit: unknown = Reflect.get(modelDefaults, key);
    // Codex reads the value as a TOML integer, so it must stay a safe one.
    if (typeof limit === "number" && Number.isSafeInteger(limit) && limit > 0) return limit;
  }
  return undefined;
}

export const AutoCompactLimitSource = Schema.Literals(["thread", "project", "provider"]);
export type AutoCompactLimitSource = typeof AutoCompactLimitSource.Type;

export const EffectiveAutoCompactLimit = Schema.Struct({
  tokens: PositiveInt,
  source: AutoCompactLimitSource,
});
export type EffectiveAutoCompactLimit = typeof EffectiveAutoCompactLimit.Type;

/**
 * Fork: the limit a thread's next turn uses and where it comes from, for display; the turn itself
 * resolves it in RuntimePolicy and the provider adapter. The model map is checked by the thread's
 * model id only: Claude's adapter also tries the catalog slug an alias resolves to, which callers
 * without the catalog cannot, so a map keyed only by that slug shows nothing for an alias.
 */
export function resolveEffectiveAutoCompactLimit(
  settings: Parameters<typeof resolveProjectAutoCompactLimit>[0] & {
    readonly providerInstances: Readonly<
      Record<string, { readonly driver: string; readonly config?: unknown } | undefined>
    >;
  },
  thread: {
    readonly autoCompactLimit?: number | null | undefined;
    readonly projectId: string | undefined;
    /** Null while the client has not resolved the thread's provider; only its own limit shows. */
    readonly modelSelection: { readonly instanceId: string; readonly model: string } | null;
  },
): EffectiveAutoCompactLimit | null {
  if (thread.autoCompactLimit != null) {
    return { tokens: thread.autoCompactLimit, source: "thread" };
  }
  if (thread.projectId === undefined || thread.modelSelection === null) return null;
  const { instanceId, model } = thread.modelSelection;
  const instance = Object.hasOwn(settings.providerInstances, instanceId)
    ? settings.providerInstances[instanceId]
    : undefined;
  // A default instance without a settings entry is named after its driver.
  const projectLimit = resolveProjectAutoCompactLimit(
    settings,
    thread.projectId,
    instance?.driver ?? instanceId,
  );
  if (projectLimit !== undefined) return { tokens: projectLimit, source: "project" };
  const config = instance?.config;
  const modelDefaults =
    typeof config === "object" && config !== null && "autoCompactLimits" in config
      ? config.autoCompactLimits
      : undefined;
  if (typeof modelDefaults !== "object" || modelDefaults === null) return null;
  const limit = modelAutoCompactLimit(modelDefaults, [model]);
  return limit === undefined ? null : { tokens: limit, source: "provider" };
}
