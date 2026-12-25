/** Fork: plan-sized slices, plan ends and extra account rows for upstream's pooled limits view. */
import { windowEndsWithPlan } from "@t3tools/shared/planEnd.fork";
import {
  type LimitAccount,
  type LimitPoolMember,
  type LimitPoolWindow,
  resetCountdown,
} from "@t3tools/shared/usageLimits";
import {
  formatCodexPrimedReset,
  formatDuration,
  formatResetsIn,
  formatUsageCredits,
} from "@t3tools/shared/usageLimitsCopy";
import { msg, useGT, useLocale, useMessages } from "gt-react";
import type { ComponentType, ReactNode } from "react";

import { usePrimarySettings } from "../../hooks/useSettings";
import { formatUpcomingTimestamp } from "../../timestampFormat";

type Resolve = ReturnType<typeof useMessages>;

/**
 * Column widths in proportion to the plan weights the pooled percentage uses. Small slices keep
 * room for a name, percentage and time (8.5rem) on wide bars and for a tap (18%) on narrow ones, but
 * never more than an equal share, so the row cannot overflow.
 */
export function poolColumnTemplate(columns: LimitPoolWindow["columns"]): string {
  const weights = columns.map((column) => (column.window ? column.weight : 1));
  // Tracks whose fr values add up to less than 1 would leave part of the bar empty.
  const smallest = Math.min(...weights);
  const equalShare = `calc((100% - ${(columns.length - 1) * 0.25}rem) / ${columns.length})`;
  return weights
    .map((weight) => `minmax(min(8.5rem, 18%, ${equalShare}), ${weight / smallest}fr)`)
    .join(" ");
}

export function resetOrEndLabel(
  account: LimitAccount,
  window: LimitPoolMember["window"],
  resolve: Resolve,
): string {
  return resolve(
    windowEndsWithPlan(account, window)
      ? msg({ context: "when the usage window ends because the plan ends" })`Ends`
      : msg({ context: "when the usage window resets" })`Resets`,
  );
}

export function formatWindowResetOrEnd(
  account: LimitAccount,
  window: LimitPoolMember["window"],
  now: number,
  resolve: Resolve,
  style?: "refill",
): string | null {
  if (!windowEndsWithPlan(account, window)) return formatResetsIn(window, now, resolve, style);
  const countdown = resetCountdown(window, now);
  if (countdown === null) return null;
  if (countdown.kind !== "in") return resolve(msg("ends now"));
  const duration = formatDuration(countdown.ms, resolve);
  return resolve(style === "refill" ? msg`ends ${{ duration }}` : msg`ends in ${{ duration }}`);
}

export function AccountDetailRows({
  account,
  now,
  Row,
}: {
  readonly account: LimitAccount;
  readonly now: number;
  readonly Row: ComponentType<{ readonly label: string; readonly children: ReactNode }>;
}) {
  const timestampFormat = usePrimarySettings((settings) => settings.timestampFormat);
  const locale = useLocale();
  const gt = useGT();
  const m = useMessages();
  const primedResets = account.codexPrimedResets?.filter(
    (reset) => reset.claims_remaining > 0 && Date.parse(reset.expires_at) > now,
  );
  return (
    <>
      {account.subscriptionEndsAt ? (
        <Row label={gt`Plan ends`}>
          {formatUpcomingTimestamp(account.subscriptionEndsAt, timestampFormat, now, undefined, m)}
        </Row>
      ) : null}
      {account.limits.usageCredits ? (
        <Row label={gt`Credits`}>{formatUsageCredits(account.limits.usageCredits, m)}</Row>
      ) : null}
      {primedResets?.map((reset) => (
        <Row key={reset.source} label={gt`Saved reset`}>
          {formatCodexPrimedReset(reset, locale, m)}
        </Row>
      ))}
    </>
  );
}
