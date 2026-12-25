import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";

/**
 * Fork: which hub readings a lapsed subscription makes obsolete. Environments read a hub at
 * different times and may run older servers, so one that noticed the lapse overrules another's
 * older reading or failed read. Keyed per hub account: a new login may share its row with the
 * lapsed one it replaces.
 */
export function lapsedHubReadings(
  readings: Iterable<{ readonly row: string; readonly account: UsageLimitSourceAccount }>,
): (row: string, account: UsageLimitSourceAccount) => boolean {
  const lapsedAt = new Map<string, number>();
  const keyOf = (row: string, account: UsageLimitSourceAccount) => `${row}\n${account.id}`;
  const readAt = (account: UsageLimitSourceAccount) => Date.parse(account.usageLimits.checkedAt);
  for (const { row, account } of readings) {
    if (!account.subscriptionLapsed) continue;
    const key = keyOf(row, account);
    lapsedAt.set(key, Math.max(lapsedAt.get(key) ?? 0, readAt(account)));
  }
  return (row, account) => {
    const at = lapsedAt.get(keyOf(row, account));
    return at !== undefined && (Boolean(account.usageLimits.unavailable) || readAt(account) <= at);
  };
}
