import * as Schema from "effect/Schema";

import { NonNegativeInt, RunId } from "./baseSchemas.ts";

/** Fork: tokens the provider reported for one delegated run's own root turns. Never quota or credits. */
export const RunUsageSummary = Schema.Struct({
  runId: RunId,
  coverage: Schema.Literals(["complete", "partial", "unknown"]).annotate({
    description:
      "complete: every turn reported counts. partial: some turns lack counts, so totals are a floor. unknown: no counts.",
  }),
  inputTokens: Schema.NullOr(NonNegativeInt),
  outputTokens: Schema.NullOr(NonNegativeInt),
  /** Present only when every measured turn reported it. */
  cachedInputTokens: Schema.optional(NonNegativeInt),
  measuredTurns: NonNegativeInt,
  unmeasuredTurns: NonNegativeInt,
  attempts: NonNegativeInt,
  retries: NonNegativeInt,
  elapsedMs: Schema.NullOr(NonNegativeInt),
  excludesNativeWork: Schema.Boolean.annotate({
    description:
      "Native subagent or compaction usage was reported but is not in the totals, since it cannot be attributed to this run alone.",
  }),
});
export type RunUsageSummary = typeof RunUsageSummary.Type;
