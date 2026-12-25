import { IsoDateTime } from "@t3tools/contracts/baseSchemas";
import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";
import * as Schema from "effect/Schema";

// CLIProxyQuotaRouter CodexPreview (a8823ec) attests both plan windows under
// the same lock as the account decision. Missing observations can also mean
// incomplete polling, even when the primary duration is a week.
const decodeWindows = Schema.decodeUnknownOption(
  Schema.Struct({ "5h": IsoDateTime, "7d": IsoDateTime }),
);
export function freshDelegateWindows(raw: unknown, after: number, now: number) {
  const windows = decodeWindows(raw);
  if (windows._tag === "None") return false;
  return [windows.value["5h"], windows.value["7d"]].every((value) => {
    const observed = Date.parse(value);
    return observed > after && observed <= now && now - observed <= 2 * 60_000;
  });
}

// Several launches can pay from one balance before the next reading, so this leaves room.
const MIN_LAUNCH_CREDITS = 1_000;
// UsageLimitSources rereads the proxy 15 minutes after its last refresh. A health check can restart
// that wait while skipping a proxy read up to 5 minutes earlier, and a slow read adds about 2. An
// older balance means the reads are failing.
const MAX_BALANCE_AGE_MS = 25 * 60_000;

/**
 * Whether credits can pay for a launch the plan cannot. Every account the proxy may pick must have
 * enough, because it names none once their plans are used up. This grants no permission to spend.
 */
export function creditsCoverLaunch(
  accounts: ReadonlyArray<Pick<UsageLimitSourceAccount, "usageLimits">>,
  now: number,
) {
  return (
    accounts.length > 0 &&
    accounts.every(({ usageLimits: { checkedAt, usageCredits } }) => {
      const age = now - Date.parse(checkedAt);
      return (
        age >= 0 &&
        age <= MAX_BALANCE_AGE_MS &&
        usageCredits?.balance !== undefined &&
        usageCredits.balance >= MIN_LAUNCH_CREDITS
      );
    })
  );
}
