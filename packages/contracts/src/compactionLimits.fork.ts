import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";

import { ProjectId } from "./baseSchemas.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";

/** Codex reads its limit as a TOML integer, so a token count stays a safe one. */
const CompactionTokens = Schema.Int.check(
  Schema.isGreaterThanOrEqualTo(1),
  Schema.isLessThanOrEqualTo(Number.MAX_SAFE_INTEGER),
);

export const CompactionLimit = Schema.Union([CompactionTokens, Schema.Literal("off")]);
export type CompactionLimit = typeof CompactionLimit.Type;

/** Fork: the context sizes a thread acts on, in tokens. An absent limit follows the rules. */
export const CompactionLimits = Schema.Struct({
  /** The agent is told its context is large. Nothing is compacted. */
  reminder: Schema.optional(CompactionLimit),
  /** T3 compacts once the model has ended its turn. */
  autoCompact: Schema.optional(CompactionLimit),
  /**
   * Claude Code or Codex compacts by itself, even during a turn. `"off"` leaves the provider on
   * its own setting; T3 never turns its compaction off, since a full context fails the turn.
   */
  provider: Schema.optional(CompactionLimit),
});
export type CompactionLimits = typeof CompactionLimits.Type;
export type CompactionLimitName = keyof CompactionLimits;
export const COMPACTION_LIMIT_NAMES = ["reminder", "autoCompact", "provider"] as const;

/** Changes one thread's limits: null returns a limit to the rules, and an absent one stays. */
export const CompactionLimitsPatch = Schema.Struct({
  reminder: Schema.optional(Schema.NullOr(CompactionLimit)),
  autoCompact: Schema.optional(Schema.NullOr(CompactionLimit)),
  provider: Schema.optional(Schema.NullOr(CompactionLimit)),
});
export type CompactionLimitsPatch = typeof CompactionLimitsPatch.Type;

export const ThreadType = Schema.Literals([
  "coordinator",
  "scheduled",
  "subagent",
  "owner",
  "regular",
]);
export type ThreadType = typeof ThreadType.Type;

/** Every given field must match. */
export const CompactionRuleMatch = Schema.Struct({
  driver: Schema.optionalKey(ProviderDriverKind),
  providerInstanceId: Schema.optionalKey(ProviderInstanceId),
  /** A model's slug or one of its aliases. */
  model: Schema.optionalKey(Schema.NonEmptyString),
  projectId: Schema.optionalKey(ProjectId),
  threadType: Schema.optionalKey(ThreadType),
});
export type CompactionRuleMatch = typeof CompactionRuleMatch.Type;

export const CompactionRule = Schema.Struct({
  match: CompactionRuleMatch,
  limits: CompactionLimits,
});
export type CompactionRule = typeof CompactionRule.Type;

export const ResolvedCompactionLimit = Schema.Struct({
  /** What the thread saves itself; absent when it follows the rules. */
  saved: Schema.optionalKey(CompactionLimit),
  effective: CompactionLimit,
  /** `unsupported`: T3 applies no limits on this provider, whatever the thread saves. */
  source: Schema.Literals(["thread", "rule", "default", "unsupported"]),
  /** The rule the limit came from. */
  match: Schema.optionalKey(CompactionRuleMatch),
});
export type ResolvedCompactionLimit = typeof ResolvedCompactionLimit.Type;

export const ResolvedCompactionLimits = Schema.Struct({
  reminder: ResolvedCompactionLimit,
  autoCompact: ResolvedCompactionLimit,
  provider: ResolvedCompactionLimit,
  /** The provider limit is at or below auto-compact, so it fires first, during a turn. */
  providerCompactsFirst: Schema.Boolean,
});
export type ResolvedCompactionLimits = typeof ResolvedCompactionLimits.Type;

/** Providers whose agents T3 tells their context size, and when, unless a rule says otherwise. */
export const DEFAULT_COMPACTION_REMINDER_TOKENS = { claudeAgent: 200_000, codex: 120_000 } as const;

const longRunning = { reminder: 200_000, autoCompact: 300_000, provider: 400_000 } as const;
export const DEFAULT_COMPACTION_RULES: ReadonlyArray<CompactionRule> = [
  { match: { threadType: "coordinator" }, limits: longRunning },
  { match: { threadType: "owner" }, limits: longRunning },
];

/**
 * A rule reaches many threads, so a new or changed one may not compact them below this. The rule
 * form and the agents' settings check apply it; the list itself can hold converted, lower ones.
 */
export const MIN_COMPACTION_RULE_TOKENS = 200_000;

export const compactionRuleBelowMinimum = ({ limits }: CompactionRule): boolean =>
  [limits.autoCompact, limits.provider].some(
    (limit) => typeof limit === "number" && limit < MIN_COMPACTION_RULE_TOKENS,
  );

export const CompactionRules = Schema.Array(CompactionRule);
export type CompactionRules = ReadonlyArray<CompactionRule>;

// Ignoring a match field this version does not know would apply the rule to more threads.
const refuseUnknownFields = { onExcessProperty: "error" } as const;
const readRule = Schema.decodeUnknownOption(CompactionRule, refuseUnknownFields);
export const decodeCompactionRules = Schema.decodeUnknownResult(
  CompactionRules,
  refuseUnknownFields,
);

/**
 * The rules as read from the settings file. A rule this version cannot read is skipped instead of
 * failing the file, and one converted from an older setting keeps a number below the minimum.
 */
export const StoredCompactionRules = Schema.Unknown.pipe(
  Schema.decodeTo(
    Schema.Array(CompactionRule),
    SchemaTransformation.transform<ReadonlyArray<typeof CompactionRule.Encoded>, unknown>({
      decode: (raw) =>
        Array.isArray(raw)
          ? raw.filter((rule) => Option.isSome(readRule(rule)))
          : DEFAULT_COMPACTION_RULES,
      encode: (rules) => rules,
    }),
  ),
  Schema.withDecodingDefault(Effect.succeed(DEFAULT_COMPACTION_RULES)),
);
