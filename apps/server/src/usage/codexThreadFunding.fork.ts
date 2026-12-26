import type {
  CodexFunding,
  CodexQuotaWait,
  OrchestrationV2AppThread,
} from "@t3tools/contracts/orchestrationV2";

type SavedFunding = Pick<
  OrchestrationV2AppThread,
  "planUsageOnly" | "codexFunding" | "codexQuotaWait"
>;

/**
 * What a saved thread means on Codex. The older `planUsageOnly` alone means `plan-only` and
 * `until-reset`. It is converted on every read and never rewritten: a saved thread doesn't say which
 * provider the flag was meant for, and Claude still uses it.
 */
export function codexThreadFunding(saved: SavedFunding): {
  readonly funding: CodexFunding;
  readonly wait: CodexQuotaWait;
} {
  const oldFlagAlone = saved.codexFunding === undefined && saved.planUsageOnly === true;
  return {
    funding: saved.codexFunding ?? (oldFlagAlone ? "plan-only" : "inherit"),
    wait: saved.codexQuotaWait ?? (oldFlagAlone ? "until-reset" : "default"),
  };
}

/**
 * What setting `planUsageOnly` saves. Off Codex it never removes a saved `plan-only`, so the limit is
 * still there when the thread returns to Codex; turning it on drops a choice that would defeat it.
 */
export function planUsageOnlyPatch(
  saved: SavedFunding,
  flag: boolean | undefined,
  codex: boolean,
): SavedFunding {
  if (flag === undefined) return {};
  if (!codex) {
    return flag && saved.codexFunding !== "plan-only"
      ? { planUsageOnly: true, codexFunding: undefined }
      : { planUsageOnly: flag };
  }
  return flag
    ? {
        planUsageOnly: true,
        codexFunding: "plan-only",
        codexQuotaWait: saved.codexQuotaWait ?? "until-reset",
      }
    : { planUsageOnly: false, codexFunding: "inherit" };
}

/** The explicit Codex choices in `input`, so a spread never overwrites a stored one with nothing. */
export function codexUsageFields(input: {
  readonly codexFunding?: CodexFunding | undefined;
  readonly codexQuotaWait?: CodexQuotaWait | undefined;
}): { codexFunding?: CodexFunding; codexQuotaWait?: CodexQuotaWait } {
  return {
    ...(input.codexFunding === undefined ? {} : { codexFunding: input.codexFunding }),
    ...(input.codexQuotaWait === undefined ? {} : { codexQuotaWait: input.codexQuotaWait }),
  };
}
