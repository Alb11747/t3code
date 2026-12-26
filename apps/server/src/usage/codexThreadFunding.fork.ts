import type { CodexFunding, CodexQuotaWait } from "@t3tools/contracts/orchestrationV2";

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
