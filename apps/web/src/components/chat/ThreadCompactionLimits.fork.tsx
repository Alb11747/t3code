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
import { useGT } from "gt-react";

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

export function CompactionLimitHelp({
  name,
  limit,
  providerCompactsFirst,
  outOfReach,
}: {
  readonly name: CompactionLimitName;
  readonly limit: ResolvedCompactionLimit;
  readonly providerCompactsFirst: boolean;
  /** Auto-compact is set higher than this model's context gets. */
  readonly outOfReach: boolean;
}) {
  const gt = useGT();
  const effect = {
    reminder: gt`Past this size the agent is told its context is large. Nothing is compacted.`,
    autoCompact: gt`Past this size T3 Code compacts the thread once the agent has ended its turn.`,
    provider: gt`Near this size Claude Code or Codex compacts by itself, even during a turn. It may cap the limit and compact earlier.`,
  };
  return (
    <>
      <span className="text-foreground">{effect[name]}</span>
      <span className="text-muted-foreground">
        {limit.source === "thread"
          ? gt`Set for this thread.`
          : gt`Set by a compaction rule in provider settings.`}
      </span>
      {name === "provider" && providerCompactsFirst ? (
        <span className="text-warning-foreground">
          {gt`This is reached before auto-compact, so the thread can compact in the middle of a turn.`}
        </span>
      ) : null}
      {name === "autoCompact" && outOfReach ? (
        <span className="text-warning-foreground">
          {gt`This model compacts by itself before this size, even during a turn. Set a lower limit to compact between turns.`}
        </span>
      ) : null}
    </>
  );
}
