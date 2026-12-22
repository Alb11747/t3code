import {
  COMPACTION_LIMIT_NAMES,
  DEFAULT_COMPACTION_REMINDER_TOKENS,
  type CompactionLimitName,
  type CompactionLimits,
  type CompactionLimitsPatch,
  type CompactionRuleMatch,
  type CompactionRules,
  type ResolvedCompactionLimit,
  type ResolvedCompactionLimits,
  type ThreadType,
} from "./compactionLimits.fork.ts";
import { isDelegatedAppThread, type OrchestrationV2AppThread } from "./orchestrationV2.ts";

type SavedLimitFields = Pick<
  OrchestrationV2AppThread,
  "compactionLimits" | "autoCompactLimit" | "codexNativeAutoCompactLimit"
>;

export type CompactionLimitsThread = SavedLimitFields &
  Pick<
    OrchestrationV2AppThread,
    "projectId" | "lineage" | "delegatedFrom" | "reportTo" | "routerCoordinator" | "scheduledTaskId"
  >;

/** The first type that fits, so a coordinator that reports to another stays a coordinator. */
export function threadTypeOf(thread: Omit<CompactionLimitsThread, "projectId">): ThreadType {
  if (thread.routerCoordinator === true) return "coordinator";
  if (thread.scheduledTaskId != null) return "scheduled";
  if (isDelegatedAppThread(thread)) return "subagent";
  if (thread.reportTo != null && thread.reportTo.on !== "never") return "owner";
  return "regular";
}

/**
 * The limits a thread saves itself. A thread saved before the three limits keeps what its numbers
 * did: the first was the reminder, and Claude also compacted at it unless the thread had a Codex
 * limit of its own, which is the only number that ever meant "the provider compacts here".
 */
export function savedCompactionLimits(thread: SavedLimitFields, driver: string): CompactionLimits {
  if (thread.compactionLimits !== undefined) return thread.compactionLimits;
  const reminder = thread.autoCompactLimit ?? undefined;
  const native = thread.codexNativeAutoCompactLimit ?? undefined;
  if (reminder === undefined && native === undefined) return {};
  return {
    ...(reminder === undefined ? {} : { reminder }),
    autoCompact: "off",
    provider: native ?? (driver === "claudeAgent" ? reminder : undefined) ?? "off",
  };
}

const hasOldLimits = (thread: SavedLimitFields): boolean =>
  thread.autoCompactLimit != null || thread.codexNativeAutoCompactLimit != null;

/** The thread fields to write for a change. An old thread's numbers move to the new shape. */
export function patchCompactionLimits(
  thread: SavedLimitFields,
  driver: string,
  patch: CompactionLimitsPatch,
) {
  const saved = savedCompactionLimits(thread, driver);
  const next: CompactionLimits = Object.fromEntries(
    COMPACTION_LIMIT_NAMES.flatMap((name) => {
      const limit = patch[name] === undefined ? saved[name] : patch[name];
      return limit == null ? [] : [[name, limit]];
    }),
  );
  return {
    compactionLimits: next,
    ...(hasOldLimits(thread) ? { autoCompactLimit: null, codexNativeAutoCompactLimit: null } : {}),
  };
}

/** Written before a thread moves to another driver, where its old numbers would change meaning. */
export const keepCompactionLimitsMeaning = (thread: SavedLimitFields, driver: string) =>
  hasOldLimits(thread) ? patchCompactionLimits(thread, driver, {}) : {};

/** What a rule can match. A model counts under its slug and each alias the instance lists. */
export interface CompactionRuleTarget {
  readonly driver: string;
  readonly providerInstanceId?: string | undefined;
  readonly model?: string | undefined;
  readonly models: ReadonlyArray<{
    readonly slug: string;
    readonly aliases?: ReadonlyArray<string> | undefined;
  }>;
  readonly projectId?: string | undefined;
  readonly threadType: ThreadType;
}

export interface CompactionLimitsInput extends Omit<
  CompactionRuleTarget,
  "projectId" | "threadType"
> {
  readonly thread: CompactionLimitsThread;
  readonly rules: CompactionRules;
}

// Ties between rules with as many fields go to the field listed first.
const MATCH_FIELDS = [
  "threadType",
  "model",
  "providerInstanceId",
  "driver",
  "projectId",
] as const satisfies ReadonlyArray<keyof CompactionRuleMatch>;

function specificity(match: CompactionRuleMatch): number {
  const given = MATCH_FIELDS.map((field) => (match[field] === undefined ? 0 : 1));
  return given.reduce<number>(
    (score, present, index) => score + present * (100 + 2 ** (MATCH_FIELDS.length - 1 - index)),
    0,
  );
}

const isSupported = (driver: string): driver is keyof typeof DEFAULT_COMPACTION_REMINDER_TOKENS =>
  driver === "claudeAgent" || driver === "codex";

/**
 * Each limit on its own: the thread's, then the most specific matching rule that sets it, then
 * the default. Values stay as saved; adapters cap the provider's at the model's own window.
 */
export function applyCompactionRules(
  saved: CompactionLimits,
  target: CompactionRuleTarget,
  allRules: CompactionRules,
): ResolvedCompactionLimits {
  const model = target.models.find(
    ({ slug, aliases }) => slug === target.model || aliases?.includes(target.model ?? "") === true,
  );
  const isModel = (name: string) =>
    name === target.model || name === model?.slug || model?.aliases?.includes(name) === true;
  // `filter` copies the list, so sorting in place leaves the settings alone.
  const rules = allRules
    .filter(
      ({ match }) =>
        (match.driver === undefined || match.driver === target.driver) &&
        (match.providerInstanceId === undefined ||
          match.providerInstanceId === target.providerInstanceId) &&
        (match.model === undefined || isModel(match.model)) &&
        (match.projectId === undefined || match.projectId === target.projectId) &&
        (match.threadType === undefined || match.threadType === target.threadType),
    )
    .sort((left, right) => specificity(right.match) - specificity(left.match));
  const resolve = (name: CompactionLimitName): ResolvedCompactionLimit => {
    const own = saved[name];
    if (!isSupported(target.driver))
      return {
        ...(own === undefined ? {} : { saved: own }),
        effective: "off",
        source: "unsupported",
      };
    if (own !== undefined) return { saved: own, effective: own, source: "thread" };
    const rule = rules.find(({ limits }) => limits[name] !== undefined);
    if (rule !== undefined)
      return { effective: rule.limits[name]!, source: "rule", match: rule.match };
    return {
      effective: name === "reminder" ? DEFAULT_COMPACTION_REMINDER_TOKENS[target.driver] : "off",
      source: "default",
    };
  };
  const limits = {
    reminder: resolve("reminder"),
    autoCompact: resolve("autoCompact"),
    provider: resolve("provider"),
  };
  const [autoCompact, provider] = [limits.autoCompact.effective, limits.provider.effective];
  return {
    ...limits,
    providerCompactsFirst: autoCompact !== "off" && provider !== "off" && provider <= autoCompact,
  };
}

export const resolveCompactionLimits = ({ thread, rules, ...provider }: CompactionLimitsInput) =>
  applyCompactionRules(
    savedCompactionLimits(thread, provider.driver),
    { ...provider, projectId: thread.projectId, threadType: threadTypeOf(thread) },
    rules,
  );

/** Only the values that apply. */
export function effectiveCompactionLimits(input: CompactionLimitsInput) {
  const { reminder, autoCompact, provider } = resolveCompactionLimits(input);
  return {
    reminder: reminder.effective,
    autoCompact: autoCompact.effective,
    provider: provider.effective,
  };
}
