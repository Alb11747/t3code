import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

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
