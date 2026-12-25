import { applyCompactionRules } from "@t3tools/contracts/resolveCompactionLimits.fork";
import {
  COMPACTION_LIMIT_NAMES,
  type CompactionLimit,
  type CompactionLimitName,
  type CompactionRule,
  type CompactionRuleMatch,
  type CompactionRules,
  MIN_COMPACTION_RULE_TOKENS,
  ThreadType,
} from "@t3tools/contracts/compactionLimits.fork";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { mSource, msg } from "gt-i18n";
import type { M, Msg } from "gt-i18n";

import { resolveProviderInstanceDisplayName } from "./providerInstanceDisplay.ts";

const COMPACTION_THREAD_TYPE_LABELS: Readonly<Record<ThreadType, string | Msg>> = {
  // The threads with the thread menu's Priority mark, whatever else they are.
  coordinator: msg({ context: "this thread goes before others when usage is short" })`Priority`,
  owner: msg("Long-running owners"),
  scheduled: msg("Scheduled threads"),
  subagent: msg("Subagents"),
  regular: msg("Other threads"),
};
export const COMPACTION_LIMIT_LABELS: Readonly<Record<CompactionLimitName, string>> = {
  reminder: msg("Reminder"),
  autoCompact: msg("Auto-compact"),
  provider: msg("Provider limit"),
};
export const COMPACTION_LIMIT_HELP: Readonly<Record<CompactionLimitName, string>> = {
  reminder: msg("Tells the agent its context is large. Compacts nothing."),
  autoCompact: msg("Compacts once the agent has ended its turn."),
  provider: msg("Claude Code or Codex compacts by itself, even during a turn."),
};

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

/** Why a draft cannot be saved. */
export function ruleProblemText(problem: RuleProblem, m: M = mSource): string {
  switch (problem.problem) {
    case "empty":
      return m(msg("Set at least one limit."));
    case "duplicate":
      return m(msg("Another rule already covers exactly these threads. Edit that one."));
    case "tokens":
      return m(
        msg`${{ limit: m(COMPACTION_LIMIT_LABELS[problem.limit]) }}: enter a whole number of tokens.`,
      );
    case "minimum":
      return m(
        msg`${{ limit: m(COMPACTION_LIMIT_LABELS[problem.limit]) }}: use at least ${{ tokens: MIN_COMPACTION_RULE_TOKENS.toLocaleString() }} tokens.`,
      );
  }
}

const DRIVERS = [
  { value: ProviderDriverKind.make("claudeAgent"), label: "Claude" },
  { value: ProviderDriverKind.make("codex"), label: "Codex" },
];
const isLimitedDriver = (driver: string) => DRIVERS.some(({ value }) => value === driver);

/** The value of a match field that covers everything. */
const ANY = "any";
const INSTANCE = "instance:";

export interface RuleOption {
  readonly value: string;
  readonly label: string;
}

/** What a machine has for its rules to match, under the names its user knows. */
export interface RuleNames {
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly instances: ReadonlyArray<RuleOption>;
  readonly projects: ReadonlyArray<RuleOption>;
}

export function compactionRuleNames(
  providers: ReadonlyArray<ServerProvider>,
  projects: ReadonlyArray<{ readonly id: string; readonly title: string }>,
): RuleNames {
  const limited = providers.filter(({ driver }) => isLimitedDriver(driver));
  return {
    providers: limited,
    instances: limited.map((provider) => ({
      value: provider.instanceId,
      label: resolveProviderInstanceDisplayName(provider),
    })),
    projects: projects.map(({ id, title }) => ({ value: id, label: title })),
  };
}

/** "Subagents · Codex": what a rule matches, with the raw ID where this client knows no name. */
export function ruleMatchLabel(
  match: CompactionRuleMatch,
  { instances, projects }: Pick<RuleNames, "instances" | "projects">,
  m: M = mSource,
): string {
  const nameOf = (options: ReadonlyArray<RuleOption>, value: string | undefined) =>
    value === undefined
      ? undefined
      : (options.find((option) => option.value === value)?.label ?? value);
  return (
    [
      match.threadType === undefined
        ? undefined
        : m(COMPACTION_THREAD_TYPE_LABELS[match.threadType]),
      nameOf(DRIVERS, match.driver),
      nameOf(instances, match.providerInstanceId),
      match.model,
      nameOf(projects, match.projectId),
    ]
      .filter((part) => part !== undefined)
      .join(" · ") || m(msg("All threads"))
  );
}

/** "Auto-compact 300k · Provider limit off": the limits a rule sets. */
export const ruleLimitsLabel = (
  { limits }: CompactionRule,
  formatTokens: (tokens: number) => string,
  m: M = mSource,
): string =>
  COMPACTION_LIMIT_NAMES.flatMap((name) => {
    const limit = limits[name];
    if (limit === undefined) return [];
    const label = m(COMPACTION_LIMIT_LABELS[name]);
    return [limit === "off" ? m(msg`${{ limit: label }} off`) : `${label} ${formatTokens(limit)}`];
  }).join(" · ");

export interface RuleMatchField {
  readonly key: "threads" | "provider" | "model" | "project";
  readonly label: string;
  readonly value: string;
  /** The first covers everything. */
  readonly options: ReadonlyArray<RuleOption>;
  /** The match after choosing an option's value here. */
  readonly choose: (value: string) => CompactionRuleMatch;
}

/** The choices of a rule form, one per part of the match. */
export function ruleMatchFields(
  match: CompactionRuleMatch,
  { providers, instances, projects }: RuleNames,
  m: M = mSource,
): ReadonlyArray<RuleMatchField> {
  const change = (fields: { readonly [Key in keyof CompactionRuleMatch]: unknown }) =>
    Object.fromEntries(
      Object.entries({ ...match, ...fields }).filter(([, value]) => value !== undefined),
    ) as CompactionRuleMatch;
  const field = (
    key: RuleMatchField["key"],
    label: string,
    anyLabel: string,
    value: string | undefined,
    options: ReadonlyArray<RuleOption>,
    choose: (value: string | undefined) => CompactionRuleMatch,
  ): RuleMatchField => ({
    key,
    label,
    value: value ?? ANY,
    options: [
      { value: ANY, label: anyLabel },
      // A saved rule can name something this client no longer lists; keep it selectable.
      ...(value === undefined || options.some((option) => option.value === value)
        ? []
        : [{ value, label: value }]),
      ...options,
    ],
    choose: (next) => choose(next === ANY ? undefined : next),
  });
  const models = providers
    .filter(
      ({ driver, instanceId }) =>
        (match.driver === undefined || driver === match.driver) &&
        (match.providerInstanceId === undefined || instanceId === match.providerInstanceId),
    )
    .flatMap((provider) => provider.models)
    .map(({ slug, name }): RuleOption => ({ value: slug, label: name }))
    .filter(({ value }, index, all) => all.findIndex((other) => other.value === value) === index);
  return [
    field(
      "threads",
      m(msg("Threads")),
      m(msg("All threads")),
      match.threadType,
      Object.entries(COMPACTION_THREAD_TYPE_LABELS).map(([value, label]) => ({
        value,
        label: m(label),
      })),
      (threadType) => change({ threadType }),
    ),
    field(
      "provider",
      m(msg("Provider")),
      m(msg("Claude and Codex")),
      match.providerInstanceId === undefined
        ? match.driver
        : `${INSTANCE}${match.providerInstanceId}`,
      [
        ...DRIVERS,
        ...instances
          .filter(({ value }) => !isLimitedDriver(value))
          .map(({ value, label }) => ({ value: `${INSTANCE}${value}`, label })),
      ],
      // The model list follows the provider, so a model from another one is dropped.
      (value) =>
        value?.startsWith(INSTANCE) === true
          ? change({
              providerInstanceId: ProviderInstanceId.make(value.slice(INSTANCE.length)),
              driver: undefined,
              model: undefined,
            })
          : change({
              driver: value === undefined ? undefined : ProviderDriverKind.make(value),
              providerInstanceId: undefined,
              model: undefined,
            }),
    ),
    field("model", m(msg("Model")), m(msg("Any model")), match.model, models, (model) =>
      change({ model }),
    ),
    field(
      "project",
      m(msg("Project")),
      m(msg("Any project")),
      match.projectId,
      projects,
      (projectId) => change({ projectId }),
    ),
  ];
}

/** The ways a rule can set one limit. */
export const limitModeOptions = (
  name: CompactionLimitName,
  m: M = mSource,
): ReadonlyArray<{ readonly value: LimitDraft["mode"]; readonly label: string }> => [
  { value: "unset", label: m(msg("From other rules")) },
  { value: "tokens", label: m(msg("At")) },
  {
    value: "off",
    label:
      name === "provider"
        ? m(msg("Provider's default"))
        : m(msg({ context: "a limit that is turned off" })`Off`),
  },
];
