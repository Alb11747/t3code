import type { ProviderTurnNoticeInput } from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";

export interface CompactionReminder {
  readonly usedTokens: number | undefined;
  readonly threshold: number;
  readonly idleBeforeMessageMs: number | null;
}

export function formatCompactionReminder({
  usedTokens,
  threshold,
  idleBeforeMessageMs,
}: CompactionReminder): string {
  if (usedTokens !== undefined && usedTokens >= threshold) {
    const position = usedTokens === threshold ? "at" : "past";
    return `This thread's context is ${usedTokens.toLocaleString("en-US")} tokens, ${position} the ideal compaction threshold of ${threshold.toLocaleString("en-US")} tokens. Consider compacting.`;
  }
  return [
    `Last reported context: ${usedTokens ?? "unknown"} tokens used.`,
    `Advisory compaction threshold: ${threshold} tokens.`,
    idleBeforeMessageMs === null
      ? "Idle before this message: no earlier turn recorded."
      : `Idle before this message: ${Math.floor(idleBeforeMessageMs / 1000)} seconds.`,
  ].join(" ");
}

export const prepareCompactionNotice = ({ threshold, ...context }: ProviderTurnNoticeInput) =>
  Effect.succeed(
    threshold === "off"
      ? undefined
      : {
          text: formatCompactionReminder({ ...context, threshold }),
          markSubmitted: Effect.void,
        },
  );
