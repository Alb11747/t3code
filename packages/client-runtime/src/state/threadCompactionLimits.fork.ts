import {
  COMPACTION_LIMIT_NAMES,
  type CompactionLimit,
  type CompactionLimitName,
  type CompactionLimitsThread,
  type ResolvedCompactionLimit,
  type ResolvedCompactionLimits,
  resolveCompactionLimits,
  type ServerConfig,
  type ServerProvider,
} from "@t3tools/contracts";
import { mSource, msg } from "gt-i18n";
import type { M } from "gt-i18n";

/**
 * The thread's limits as its server applies them. A server from before the rules knows only what
 * the thread itself saves, so the default rules this client would read are left out there.
 */
export function threadCompactionLimits(
  thread: CompactionLimitsThread & {
    readonly modelSelection: { readonly instanceId: string; readonly model: string };
  },
  provider: Pick<ServerProvider, "driver" | "models"> | null,
  config: Pick<ServerConfig, "environment" | "settings"> | null,
): ResolvedCompactionLimits | null {
  if (provider === null || config === null) return null;
  return resolveCompactionLimits({
    thread,
    rules:
      config.environment.capabilities.compactionRules === true
        ? config.settings.compactionRules
        : [],
    driver: provider.driver,
    providerInstanceId: thread.modelSelection.instanceId,
    model: thread.modelSelection.model,
    models: provider.models,
  });
}

/** Where the context first compacts: T3's limit after a turn, or the provider's own. */
export function compactionPoint(
  limits: ResolvedCompactionLimits | null,
  /** The provider's report wins over the requested limit, which it may cap. */
  reported: number | null,
): number | null {
  const tokens = (limit: CompactionLimit | undefined) =>
    typeof limit === "number" ? limit : undefined;
  const points = [
    tokens(limits?.autoCompact.effective),
    reported ?? tokens(limits?.provider.effective),
  ].filter((point) => point !== undefined);
  return points.length === 0 ? null : Math.min(...points);
}

/** The provider compacts by itself before T3's limit is reached, so that limit never applies. */
export function autoCompactOutOfReach(
  limits: ResolvedCompactionLimits | null,
  usage: { readonly autoCompactThreshold: number | null; readonly maxTokens: number | null },
): boolean {
  const limit = limits?.autoCompact.effective;
  const ceiling = usage.autoCompactThreshold ?? usage.maxTokens;
  return typeof limit === "number" && ceiling !== null && ceiling > 0 && limit >= ceiling;
}

/** The limits someone set, on the thread or in a rule. Defaults and other providers show none. */
export function shownCompactionLimits(
  limits: ResolvedCompactionLimits | null,
): ReadonlyArray<readonly [CompactionLimitName, ResolvedCompactionLimit]> {
  if (limits === null) return [];
  return COMPACTION_LIMIT_NAMES.map((name) => [name, limits[name]] as const).filter(
    ([, { source }]) => source === "thread" || source === "rule",
  );
}

/** Why a shown limit does not work as set. */
export function compactionLimitWarning(
  name: CompactionLimitName,
  problems: {
    readonly providerCompactsFirst: boolean;
    /** Auto-compact is set higher than this model's context gets. */
    readonly outOfReach: boolean;
  },
  m: M = mSource,
): string | null {
  if (name === "provider" && problems.providerCompactsFirst) {
    return m(
      msg(
        "This is reached before auto-compact, so the thread can compact in the middle of a turn.",
      ),
    );
  }
  if (name === "autoCompact" && problems.outOfReach) {
    return m(
      msg(
        "This model compacts by itself before this size, even during a turn. Set a lower limit to compact between turns.",
      ),
    );
  }
  return null;
}
