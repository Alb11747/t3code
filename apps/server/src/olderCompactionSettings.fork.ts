import {
  type CompactionLimits,
  DEFAULT_COMPACTION_RULES,
} from "@t3tools/contracts/compactionLimits.fork";
import * as Predicate from "effect/Predicate";

type Json = Readonly<Record<string, unknown>>;

const entries = (value: unknown): ReadonlyArray<readonly [string, unknown]> =>
  Predicate.isObject(value) ? Object.entries(value) : [];

const without = (value: Json, key: string): Json => {
  const { [key]: _removed, ...rest } = value;
  return rest;
};

/** Codex only reminded at its number. Claude Code also compacted there. */
function limitsOf(driver: unknown, tokens: unknown): CompactionLimits | undefined {
  if (typeof tokens !== "number" || !Number.isSafeInteger(tokens) || tokens < 1) return undefined;
  if (driver === "codex") return { reminder: tokens };
  return driver === "claudeAgent" ? { reminder: tokens, provider: tokens } : undefined;
}

/**
 * Fork: reads a settings file's older compaction defaults (`autoCompactLimits` per instance and
 * model, `defaultAutoCompactLimits` per project and driver) as rules, and drops the old keys.
 * Every read converts them again until the next save writes the rules.
 */
export function readOlderCompactionSettings(file: unknown): unknown {
  if (!Predicate.isObject(file)) return file;
  const models = entries(file.providerInstances).flatMap(([providerInstanceId, instance]) => {
    if (!Predicate.isObject(instance) || !Predicate.isObject(instance.config)) return [];
    const { driver } = instance;
    return entries(instance.config.autoCompactLimits).flatMap(([model, tokens]) => {
      const limits = limitsOf(driver, tokens);
      return limits === undefined ? [] : [{ driver, match: { providerInstanceId, model }, limits }];
    });
  });
  const projects = entries(file.projectSettingsOverrides).flatMap(([projectId, overrides]) =>
    Predicate.isObject(overrides)
      ? entries(overrides.defaultAutoCompactLimits).flatMap(([driver, tokens]) => {
          const limits = limitsOf(driver, tokens);
          return limits === undefined ? [] : [{ driver, match: { driver, projectId }, limits }];
        })
      : [],
  );
  // A project's number outranked a model's. As rules the two tie, so the pair needs one of its own.
  const both = projects.flatMap(({ driver, match: { projectId }, limits }) =>
    models
      .filter((model) => model.driver === driver)
      .map((model) => ({ match: { ...model.match, projectId }, limits })),
  );
  const converted = [...models, ...projects, ...both].map(({ match, limits }) => ({
    match,
    limits,
  }));
  const saved = file.compactionRules ?? DEFAULT_COMPACTION_RULES;
  return {
    ...without(file, "defaultAutoCompactLimits"),
    ...(converted.length === 0 || !Array.isArray(saved)
      ? {}
      : { compactionRules: [...saved, ...converted] }),
    ...(Predicate.isObject(file.providerInstances) && {
      providerInstances: Object.fromEntries(
        entries(file.providerInstances).map(([id, instance]) => [
          id,
          Predicate.isObject(instance) && Predicate.isObject(instance.config)
            ? { ...instance, config: without(instance.config as Json, "autoCompactLimits") }
            : instance,
        ]),
      ),
    }),
    ...(Predicate.isObject(file.projectSettingsOverrides) && {
      projectSettingsOverrides: Object.fromEntries(
        entries(file.projectSettingsOverrides).map(([id, overrides]) => [
          id,
          Predicate.isObject(overrides)
            ? without(overrides as Json, "defaultAutoCompactLimits")
            : overrides,
        ]),
      ),
    }),
  };
}
