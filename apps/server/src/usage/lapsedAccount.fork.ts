import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";

const endedBy = (subscriptionEndsAt: string | undefined, readAt: string) =>
  subscriptionEndsAt !== undefined && Date.parse(subscriptionEndsAt) <= Date.parse(readAt);

/**
 * Fork: marks a failed read whose account is past its declared subscription end and was refused by
 * the provider itself. Neither is proof alone: a declared end can be wrong or already renewed, and
 * live Claude accounts are throttled (429) now and then. Lapsed ones get 403 and 429 in turn.
 */
export const lapsedMark = (
  subscriptionEndsAt: string | undefined,
  readAt: string,
  providerStatus: number | undefined,
): Pick<UsageLimitSourceAccount, "subscriptionLapsed"> =>
  providerStatus !== undefined &&
  providerStatus >= 400 &&
  providerStatus < 500 &&
  endedBy(subscriptionEndsAt, readAt)
    ? { subscriptionLapsed: true }
    : {};

/** Fork: a read that failed before reaching the provider says nothing new, so the mark stays. */
export const keepsLapse = (
  previous: UsageLimitSourceAccount | undefined,
  account: UsageLimitSourceAccount,
) =>
  previous?.subscriptionLapsed === true &&
  endedBy(account.subscriptionEndsAt, account.usageLimits.checkedAt);
