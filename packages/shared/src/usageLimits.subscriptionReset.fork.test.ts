import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { describe, expect, it } from "vite-plus/test";

import { collectLimitAccounts, collectLimitPools } from "./usageLimits.ts";

describe("subscription reset displays", () => {
  const checkedAt = "2026-09-03T11:00:00.000Z";
  const early = "2026-09-03T14:00:00.000Z";
  const late = "2026-09-06T12:00:00.000Z";
  it.each([
    {
      end: "2026-09-03T13:00:00.000Z",
      session: "2026-09-03T13:00:00.000Z",
      weekly: "2026-09-03T13:00:00.000Z",
    },
    { end: "2026-09-04T00:00:00.000Z", session: early, weekly: "2026-09-04T00:00:00.000Z" },
    { end: late, session: early, weekly: late },
    { end: undefined, session: early, weekly: late },
  ])("caps only reported resets at $end", ({ end, session, weekly }) => {
    const windows = [
      { id: "5h", kind: "session", label: "Session", usedPercent: 12, resetsAt: early },
      { id: "7d", kind: "weekly", label: "Weekly", usedPercent: 34, resetsAt: late },
      { id: "scoped", kind: "weekly", label: "Scoped", usedPercent: 56 },
      { id: "idle", kind: "session", label: "Idle session", usedPercent: 0 },
      { id: "monthly", kind: "monthly", label: "Monthly", usedPercent: 78, resetsAt: late },
    ] as const;
    const limits = { checkedAt, windows };
    const result = collectLimitAccounts(
      new Map([
        [
          EnvironmentId.make("local"),
          {
            entry: { target: { label: "Local" } },
            serverConfig: {
              providers: [],
              usageLimitSources: [
                {
                  id: UsageLimitSourceId.make("hub"),
                  kind: "cliproxy",
                  label: "Hub",
                  checkedAt,
                  accounts: ["claudeAgent", "codex"].map((driver) => ({
                    id: `${driver}.json`,
                    driver: ProviderDriverKind.make(driver),
                    subscriptionEndsAt: end,
                    usageLimits: limits,
                  })),
                },
              ],
            },
          },
        ],
      ]),
    );
    expect(result.map((account) => account.limits.windows)).toEqual(
      ["claudeAgent", "codex"].map(() => [
        { ...windows[0], resetsAt: session },
        { ...windows[1], resetsAt: weekly },
        windows[2],
        windows[3],
        windows[4],
      ]),
    );
    expect(limits.windows[1].resetsAt).toBe(late);
  });

  const beforeWeekly = "2026-09-04T00:00:00.000Z";
  const afterWeekly = "2026-09-07T00:00:00.000Z";
  // Two equal plans, so an account's refill is half its used share.
  it.each([
    { name: "plan ends before the weekly reset", end: beforeWeekly, used: 40, refills: [20, 0] },
    { name: "plan ends at the weekly reset", end: late, used: 40, refills: [20, 0] },
    { name: "plan ends after the weekly reset", end: afterWeekly, used: 40, refills: [20, 40] },
    { name: "plan does not end", end: undefined, used: 40, refills: [20, 40] },
    { name: "plan ends before both", end: "2026-09-03T13:00:00.000Z", used: 40, refills: [0, 0] },
    { name: "spent week, plan ends first", end: beforeWeekly, used: 100, refills: [0, 0] },
    { name: "spent week resets first", end: afterWeekly, used: 100, refills: [100, 100] },
  ])("counts only refills the plan lives to see: $name", ({ end, used, refills }) => {
    const claude = ProviderDriverKind.make("claudeAgent");
    const account = (id: string, weeklyUsed: number, subscriptionEndsAt?: string) => ({
      id,
      driver: claude,
      email: `${id}@example.com`,
      plan: "Claude Max 5x",
      subscriptionEndsAt,
      usageLimits: {
        checkedAt,
        windows: [
          {
            id: "five_hour",
            kind: "session" as const,
            label: "Session",
            usedPercent: 20,
            resetsAt: early,
          },
          {
            id: "seven_day",
            kind: "weekly" as const,
            label: "Weekly",
            usedPercent: weeklyUsed,
            resetsAt: late,
          },
        ],
      },
    });
    const accounts = collectLimitAccounts(
      new Map([
        [
          EnvironmentId.make("local"),
          {
            entry: { target: { label: "Local" } },
            serverConfig: {
              providers: [],
              usageLimitSources: [
                {
                  id: UsageLimitSourceId.make("hub"),
                  kind: "cliproxy",
                  label: "Hub",
                  checkedAt,
                  accounts: [account("ending", used, end), account("other", 10)],
                },
              ],
            },
          },
        ],
      ]),
    );
    const windows = collectLimitPools(accounts, Date.parse(checkedAt))[0]!.windows;
    const ending = windows.map((pool) => ({
      refill: pool.members.find((member) => member.account.email === "ending@example.com")!
        .refillPercent,
      restores: pool.resets.find((reset) => reset.member.account.email === "ending@example.com")!
        .restoresPercent,
    }));
    expect(windows.map((pool) => pool.kind)).toEqual(["session", "weekly"]);
    expect(ending).toEqual(refills.map((refill) => ({ refill, restores: refill / 2 })));
  });
});
