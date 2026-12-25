import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { expect, it } from "vite-plus/test";

import {
  accountReleaseCopy,
  groupAccountHolds,
  releasedHoldKeys,
  type RoutingHold,
} from "./accountHolds.fork.ts";

const ONE = RouterAccountAlias.make("account-1111111111111111");
const TWO = RouterAccountAlias.make("account-2222222222222222");

const hold = (thread: string, account: RouterAccountAlias, overrides: Partial<RoutingHold> = {}) =>
  ({
    account,
    kind: "keep_warm",
    runNow: true,
    releaseAt: "2026-12-23T18:00:00.000Z",
    resetAt: "2026-12-23T20:00:00.000Z",
    thread: { id: ThreadId.make(thread), title: thread },
    session: null,
    ...overrides,
  }) satisfies RoutingHold;

it("counts what Run now can send per account and clears only what it released", () => {
  const held = [
    hold("a1", ONE),
    hold("a1", ONE, { kind: "pin" }),
    hold("a2", ONE),
    hold("a3", ONE, { kind: "pin", runNow: undefined }),
    hold("b1", TWO, { runNow: undefined, accountSpent: true }),
    { ...hold("c1", ONE), account: null },
  ];
  const groups = groupAccountHolds(held, new Set());
  expect(groups.map(({ account, runnable, atLimit }) => [account, runnable, atLimit])).toEqual([
    [ONE, 2, false],
    [TWO, 0, true],
    [null, 0, false],
  ]);

  const ran = new Set(releasedHoldKeys(groups[0]!.holds, { released: [ThreadId.make("a1")] }));
  const threads = (holds: ReadonlyArray<RoutingHold>) =>
    groupAccountHolds(holds, ran).flatMap((group) => group.holds.map((entry) => entry.thread?.id));
  expect(threads(held)).toEqual(["a2", "a3", "b1", "c1"]);
  // The router held the released thread again.
  expect(threads([hold("a1", ONE, { releaseAt: "2026-12-23T19:00:00.000Z" })])).toEqual(["a1"]);
});

it("says once why threads stayed held", () => {
  const result = {
    sourceId: "hub",
    account: "one",
    released: [],
    skipped: ["a", "b"].map((id) => ({
      threadId: ThreadId.make(id),
      reason: "Waits for its pin.",
    })),
    failed: [{ threadId: ThreadId.make("c"), detail: "The router refused." }],
  };
  expect(accountReleaseCopy(result, "Work")).toEqual({
    title: "No held threads ran on Work",
    description: "2 skipped. 1 failed. The router refused. Waits for its pin.",
  });
});
