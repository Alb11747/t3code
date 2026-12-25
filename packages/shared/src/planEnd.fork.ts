/** Fork: quota windows of a subscription that ends before they reset. */
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";

import type { LimitAccount } from "./usageLimits.ts";

type PlanEnd = Pick<LimitAccount, "subscriptionEndsAt">;
type ResetClock = Pick<ServerProviderUsageWindow, "resetsAt">;

/** `collectLimitAccounts` caps `resetsAt` at the plan end, so equal times mean an end, not a reset. */
export function windowEndsWithPlan(account: PlanEnd, window: ResetClock): boolean {
  return (
    account.subscriptionEndsAt !== undefined &&
    window.resetsAt !== undefined &&
    Date.parse(window.resetsAt) === Date.parse(account.subscriptionEndsAt)
  );
}

/** Nothing comes back at or after the plan end. Monthly resets are not capped, so compare times. */
export function withoutRefillAfterPlanEnd<
  Member extends {
    readonly account: PlanEnd;
    readonly window: ResetClock;
    readonly refillPercent: number;
  },
>(member: Member): Member {
  const { account, window } = member;
  return account.subscriptionEndsAt !== undefined &&
    window.resetsAt !== undefined &&
    Date.parse(window.resetsAt) >= Date.parse(account.subscriptionEndsAt)
    ? { ...member, refillPercent: 0 }
    : member;
}
