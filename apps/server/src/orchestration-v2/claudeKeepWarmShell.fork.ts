import type { ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import type { RunId } from "@t3tools/contracts/baseSchemas";

/**
 * The hold behind the active run's open keep-warm stall notice, for the thread shell. Between runs
 * it is the hold of a native subagent that still works, which has no run of its own to show it.
 */
export function deriveKeepWarmHold(
  activeRunId: RunId | null,
  turnItems: ReadonlyArray<OrchestrationV2TurnItem>,
): ClaudeKeepWarmHold | null {
  let own: ClaudeKeepWarmHold | undefined;
  let subagent: ClaudeKeepWarmHold | undefined;
  for (const item of turnItems) {
    if (item.status !== "running") continue;
    if (item.type === "subagent") subagent ??= item.routerHold ?? undefined;
    else if (item.type === "system_notice" && activeRunId !== null && item.runId === activeRunId)
      own ??= item.keepWarm;
  }
  if (activeRunId === null) return subagent ?? null;
  if (own === undefined) return null;
  // One router row feeds both, so equal times mean the notice shows the subagent's wait.
  return subagent?.subagentThreadId !== undefined &&
    subagent.releaseAt === own.releaseAt &&
    subagent.account === own.account
    ? { ...own, subagentThreadId: subagent.subagentThreadId }
    : own;
}

/** The shell's two views of that hold, for constructors that build a shell directly. */
export function keepWarmShellFields(
  activeRunId: RunId | null,
  turnItems: ReadonlyArray<OrchestrationV2TurnItem>,
) {
  const keepWarmHold = deriveKeepWarmHold(activeRunId, turnItems);
  return { keepWarmStalled: keepWarmHold !== null, keepWarmHold };
}
