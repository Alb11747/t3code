import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { sameCodexAdmissionContext } from "@t3tools/contracts/providerUsageLimits";
import type { UsageVerdict } from "../usage/ThreadUsageCheck.fork.ts";

// Admission expiry is a recheck deadline. Only a matching, recently requested
// advisory with an explicit quota reset can establish the length of the wait.
// Claude's startHeld is owned by a running delegate worker and can also be a
// model cooldown. Neither it nor a router warm stall is a transferable start.
export function heldQuota(run: OrchestrationV2Run, reading: UsageVerdict, now: number) {
  const hold = run.codexUsageHold;
  const context = hold?.admissionContext;
  if (
    run.status !== "starting" ||
    !run.activeAttemptId ||
    run.startHeld ||
    run.queueHeld ||
    run.outageHeld ||
    run.waitsForBackgroundWork ||
    run.allowCodexCredits ||
    run.deliveryUncertain ||
    run.boundaryOffer ||
    run.joinedRunId ||
    hold?.reason !== "usage-limit" ||
    hold.expectedResetAt ||
    !context ||
    context.route !== "hub" ||
    !context.sourceIdentity ||
    !context.sourceId ||
    context.pin ||
    context.grant ||
    context.funding !== "plan-only" ||
    context.generation === "unverified" ||
    context.instanceId !== run.providerInstanceId ||
    context.model !== run.modelSelection.model ||
    !(Date.parse(hold.evidenceExpiresAt ?? "") > now) ||
    reading.status !== "limited" ||
    reading.recovered ||
    reading.expectation ||
    reading.route !== "hub" ||
    !reading.context ||
    !sameCodexAdmissionContext(context, reading.context) ||
    !(Date.parse(reading.evidenceExpiresAt ?? "") > now)
  )
    return;
  const advisory = reading.switchAdvisory;
  if (!advisory || !(advisory.checkedAt <= now && now < advisory.expiresAt && advisory.retry > now))
    return;
  return { token: hold.token, attemptId: run.activeAttemptId, context, ...advisory };
}

export function worthSwitching(retry: number, first: number, now: number, cost: number) {
  return (
    Number.isSafeInteger(cost) &&
    cost > 0 &&
    first <= now &&
    retry > first + 10 * 60_000 &&
    retry > now + cost
  );
}
