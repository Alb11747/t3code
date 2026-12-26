import type { ContextWindowSnapshot } from "@t3tools/client-runtime/state/context-window";
import { compactionPoint } from "@t3tools/client-runtime/state/thread-compaction-limits";
import type { ResolvedCompactionLimits } from "@t3tools/contracts/compactionLimits.fork";

export function contextMeter(
  usage: ContextWindowSnapshot,
  limits: ResolvedCompactionLimits | null,
) {
  const window = usage.maxTokens != null && usage.maxTokens > 0 ? usage.maxTokens : null;
  const provider = limits?.provider.effective;
  const maxTokens =
    window !== null && typeof provider === "number" && provider > 0
      ? Math.min(window, provider)
      : window;
  const used =
    maxTokens === null
      ? null
      : Math.round(Math.max(0, Math.min(100, (usage.usedTokens / maxTokens) * 100)));
  const marks = new Set([
    limits?.reminder.effective,
    limits?.autoCompact.effective,
    compactionPoint(limits, usage.autoCompactThreshold ?? null),
  ]);
  const ticks = Array.from(marks).flatMap((mark) =>
    typeof mark === "number" && maxTokens !== null && mark > 0 && mark < maxTokens
      ? [(mark / maxTokens) * 100]
      : [],
  );
  return { maxTokens, used, ticks, providerIsMax: maxTokens !== null && provider === maxTokens };
}
