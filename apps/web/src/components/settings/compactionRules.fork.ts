import {
  applyCompactionRules,
  COMPACTION_LIMIT_NAMES,
  type CompactionLimit,
  type CompactionLimitName,
  type CompactionRule,
  type CompactionRuleMatch,
  type CompactionRules,
  MIN_COMPACTION_RULE_TOKENS,
  type ServerProvider,
  ThreadType,
} from "@t3tools/contracts";

export interface LimitDraft {
  readonly mode: "unset" | "off" | "tokens";
  readonly tokens: string;
}

export interface RuleDraft {
  readonly match: CompactionRuleMatch;
  readonly limits: Readonly<Record<CompactionLimitName, LimitDraft>>;
}

export type RuleProblem =
  | { readonly problem: "empty" | "duplicate" }
  | { readonly problem: "tokens" | "minimum"; readonly limit: CompactionLimitName };

const draftLimit = (limit: CompactionLimit | undefined): LimitDraft =>
  limit === undefined
    ? { mode: "unset", tokens: "" }
    : limit === "off"
      ? { mode: "off", tokens: "" }
      : { mode: "tokens", tokens: String(limit) };

export const draftOfRule = ({ match, limits }: CompactionRule): RuleDraft => ({
  match,
  limits: {
    reminder: draftLimit(limits.reminder),
    autoCompact: draftLimit(limits.autoCompact),
    provider: draftLimit(limits.provider),
  },
});

const matchKey = (match: CompactionRuleMatch) =>
  JSON.stringify([
    match.driver,
    match.providerInstanceId,
    match.model,
    match.projectId,
    match.threadType,
  ]);

/** The rule a draft describes, or the first reason it cannot be saved beside `others`. */
export function ruleFromDraft(
  { match, limits: drafts }: RuleDraft,
  others: CompactionRules,
): { readonly rule: CompactionRule } | RuleProblem {
  const limits: { [Name in CompactionLimitName]?: CompactionLimit } = {};
  for (const limit of COMPACTION_LIMIT_NAMES) {
    const { mode, tokens } = drafts[limit];
    if (mode === "unset") continue;
    if (mode === "off") {
      limits[limit] = "off";
      continue;
    }
    const digits = tokens.replaceAll(/[\s,._']/g, "");
    const value = /^\d+$/.test(digits) ? Number(digits) : Number.NaN;
    if (!Number.isSafeInteger(value) || value < 1) return { problem: "tokens", limit };
    if (limit !== "reminder" && value < MIN_COMPACTION_RULE_TOKENS)
      return { problem: "minimum", limit };
    limits[limit] = value;
  }
  if (Object.keys(limits).length === 0) return { problem: "empty" };
  if (others.some((rule) => matchKey(rule.match) === matchKey(match)))
    return { problem: "duplicate" };
  return { rule: { match, limits } };
}

/**
 * Whether some thread the rule reaches would have its provider compact during a turn, because the
 * provider's limit there is at or below auto-compact and the rule sets one of the two.
 */
export function ruleCompactsDuringTurn(
  rule: CompactionRule,
  rules: CompactionRules,
  providers: ReadonlyArray<Pick<ServerProvider, "instanceId" | "driver" | "models">>,
): boolean {
  const { match } = rule;
  const provider = providers.find(({ instanceId }) => instanceId === match.providerInstanceId);
  const driver = match.driver ?? provider?.driver;
  return (driver === undefined ? ["claudeAgent", "codex"] : [driver]).some((driver) =>
    (match.threadType === undefined ? ThreadType.literals : [match.threadType]).some(
      (threadType) => {
        const { autoCompact, provider, providerCompactsFirst } = applyCompactionRules(
          {},
          {
            driver,
            providerInstanceId: match.providerInstanceId,
            model: match.model,
            models: providers.flatMap(({ models }) => models),
            projectId: match.projectId,
            threadType,
          },
          rules,
        );
        return providerCompactsFirst && (autoCompact.match === match || provider.match === match);
      },
    ),
  );
}
