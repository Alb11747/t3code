import type { DelegateStartHold, OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";

/**
 * Why T3's launch queue is still holding this run. A crash, a stop or a new attempt leaves the
 * stored value behind, so it counts only for the attempt being started. A Codex admission hold
 * says more about the same wait and wins. ProjectionStore's shell query mirrors this.
 */
export function activeStartHold(
  run:
    | Pick<OrchestrationV2Run, "status" | "activeAttemptId" | "codexUsageHold" | "startHeld">
    | null
    | undefined,
): DelegateStartHold | undefined {
  const held = run?.startHeld;
  if (
    held == null ||
    run?.status !== "starting" ||
    run.codexUsageHold != null ||
    held.attemptId !== run.activeAttemptId
  )
    return undefined;
  return { reason: held.reason, until: held.until };
}

const START_HOLD_REASONS: Record<DelegateStartHold["reason"], string> = {
  usage_limit: "a usage limit was reported for its provider",
  provider_busy: "its provider is limiting new requests",
  checkout_busy: "another agent is starting in the same worktree",
  start_slots: "other agents are starting ahead of it",
};

/** One sentence for an agent waiting on a start that T3 itself is holding. */
export const startHoldNotice = ({ reason, until }: DelegateStartHold) =>
  `T3 has not launched this turn yet: ${START_HOLD_REASONS[reason]}. ${
    until === null ? "It launches when that clears." : `It should launch after ${until}.`
  }`;
