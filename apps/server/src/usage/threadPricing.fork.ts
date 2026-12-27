import type { TokenRates } from "./usagePricing.ts";

export function priceStoredTurn(
  rate: TokenRates,
  inputTokens: number,
  outputTokens: number,
  row: {
    readonly cachedInputTokens?: number | null | undefined;
    readonly cacheCreationTokens?: number | null | undefined;
  },
) {
  // Stored counts are per-turn totals (not per-request), so use base rates to avoid overcharging.
  const cachedTokens = Math.min(inputTokens, Math.max(0, row.cachedInputTokens ?? 0));
  const cacheWrite = Math.min(
    Math.max(0, inputTokens - cachedTokens),
    Math.max(0, row.cacheCreationTokens ?? 0),
  );
  const uncached = Math.max(0, inputTokens - cachedTokens - cacheWrite);
  return (
    uncached * rate.inputCostPerToken +
    cachedTokens * (rate.cacheReadCostPerToken ?? rate.inputCostPerToken) +
    cacheWrite * rate.cacheCreationCostPerToken +
    outputTokens * rate.outputCostPerToken
  );
}
