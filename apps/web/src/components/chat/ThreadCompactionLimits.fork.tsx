import { compactionLimitWarning } from "@t3tools/client-runtime/state/thread-compaction-limits";
import type {
  CompactionLimitName,
  ResolvedCompactionLimit,
} from "@t3tools/contracts/compactionLimits.fork";
import { useGT, useMessages } from "gt-react";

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
  const warning = compactionLimitWarning(
    name,
    { providerCompactsFirst, outOfReach },
    useMessages(),
  );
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
      {warning === null ? null : <span className="text-warning-foreground">{warning}</span>}
    </>
  );
}
