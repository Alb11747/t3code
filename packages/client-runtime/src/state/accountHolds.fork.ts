import type { ClaudeKeepWarmAccountReleaseResult } from "@t3tools/contracts/claudeKeepWarm.fork";
import type { ThreadAccountRouting } from "@t3tools/contracts/threadAccount.fork";
import { mSource, msg } from "gt-i18n";
import type { M } from "gt-i18n";

export type RoutingHold = NonNullable<NonNullable<ThreadAccountRouting>["held"]>[number];

/** The router's next hold on the same thread has another `releaseAt`, so its key differs. */
const holdKey = (hold: RoutingHold) => `${hold.thread?.id}:${hold.releaseAt}`;

export interface AccountHolds {
  /** The router's alias, or null for a hold whose account the router did not name. */
  readonly account: string | null;
  readonly holds: ReadonlyArray<RoutingHold>;
  /** Distinct threads Run now can send on this account. */
  readonly runnable: number;
  readonly atLimit: boolean;
}

/**
 * A hub's held requests by account. `ran` leaves out requests just released, because the read
 * after a release can still list a request the router is about to forward.
 */
export function groupAccountHolds(
  held: ReadonlyArray<RoutingHold> | undefined,
  ran: ReadonlySet<string>,
): ReadonlyArray<AccountHolds> {
  const groups = new Map<string | null, Array<RoutingHold>>();
  for (const hold of held ?? []) {
    if (ran.has(holdKey(hold))) continue;
    const holds = groups.get(hold.account);
    if (holds) holds.push(hold);
    else groups.set(hold.account, [hold]);
  }
  return [...groups].map(([account, holds]) => {
    const runnable =
      account === null
        ? 0
        : new Set(holds.flatMap((hold) => (hold.runNow && hold.thread ? [hold.thread.id] : [])))
            .size;
    return {
      account,
      holds,
      runnable,
      atLimit: runnable === 0 && holds.some((hold) => hold.accountSpent),
    };
  });
}

/** The keys to add to `ran` after `result` released some of `holds`. */
export function releasedHoldKeys(
  holds: ReadonlyArray<RoutingHold>,
  result: Pick<ClaudeKeepWarmAccountReleaseResult, "released">,
): ReadonlyArray<string> {
  return holds
    .filter((hold) => hold.thread && result.released.includes(hold.thread.id))
    .map(holdKey);
}

/** What an account's Run now did: how many ran, how many did not, and each distinct reason. */
export function accountReleaseCopy(
  { released, skipped, failed }: ClaudeKeepWarmAccountReleaseResult,
  account: string,
  resolve: M = mSource,
): { readonly title: string; readonly description: string } {
  return {
    title: resolve(
      released.length === 0
        ? msg`No held threads ran on ${{ account }}`
        : released.length === 1
          ? msg`Ran 1 held thread on ${{ account }}`
          : msg`Ran ${{ released: released.length }} held threads on ${{ account }}`,
    ),
    description: [
      skipped.length > 0 ? resolve(msg`${{ count: skipped.length }} skipped.`) : undefined,
      failed.length > 0 ? resolve(msg`${{ count: failed.length }} failed.`) : undefined,
      ...new Set([...failed.map((entry) => entry.detail), ...skipped.map((entry) => entry.reason)]),
    ]
      .filter(Boolean)
      .join(" "),
  };
}
