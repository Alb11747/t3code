import { describe, expect, it } from "@effect/vitest";
import {
  ProviderDriverKind,
  ProviderInstanceId,
  RouterAccountAlias,
  UsageLimitSourceId,
} from "@t3tools/contracts";
import type { ServerProviderUsageLimits, UsageLimitSourceSnapshot } from "@t3tools/contracts";

import { readTurnUsageSnapshot } from "./turnUsageReminder.fork.ts";

const NOW = Date.parse("2026-12-05T09:10:00Z");
const LIMITS = {
  checkedAt: "2026-12-05T09:00:00Z",
  windows: [
    {
      id: "primary",
      label: "Session",
      kind: "session",
      usedPercent: 42,
      resetsAt: "2026-12-05T06:00:00-05:00",
    },
    {
      id: "secondary",
      label: "Weekly",
      kind: "weekly",
      usedPercent: 67,
      resetsAt: "2026-12-09T14:00:00Z",
    },
  ],
} as const satisfies ServerProviderUsageLimits;
const [SESSION, WEEK] = LIMITS.windows;
const CODEX = ProviderDriverKind.make("codex");
const CLAUDE = ProviderDriverKind.make("claudeAgent");
const NATIVE = {
  instanceId: ProviderInstanceId.make("codex"),
  driver: CODEX,
  enabled: true,
  auth: { status: "authenticated", label: "ChatGPT Pro" } as const,
  usageLimits: LIMITS,
};

const HUB = {
  id: UsageLimitSourceId.make("quotas"),
  label: "Hub",
  kind: "cliproxy",
  checkedAt: LIMITS.checkedAt,
  accounts: [
    {
      id: "first",
      email: "work@example.com",
      driver: CLAUDE,
      usageLimits: { ...LIMITS, windows: [{ ...SESSION, usedPercent: 100 }, WEEK] },
    },
    {
      id: "second",
      plan: "Claude Max",
      routerAlias: RouterAccountAlias.make("account-0000000000000002"),
      driver: CLAUDE,
      usageLimits: { ...LIMITS, checkedAt: "2026-12-05T08:59:00Z", windows: [WEEK] },
    },
    {
      id: "third",
      plan: "ChatGPT Plus",
      driver: CODEX,
      usageLimits: { ...LIMITS, windows: [{ ...SESSION, resetsAt: "2026-12-05T09:05:00Z" }, WEEK] },
    },
    {
      id: "fourth",
      email: "spare@example.com",
      driver: CODEX,
      usageLimits: { ...LIMITS, checkedAt: "2026-12-05T08:45:00Z" },
    },
    {
      id: "fifth",
      email: "spare@example.net",
      driver: CODEX,
      usageLimits: { ...LIMITS, windows: [WEEK] },
    },
    {
      id: "ended",
      email: "work@example.net",
      driver: CLAUDE,
      subscriptionEndsAt: "2026-12-05T08:59:00Z",
      usageLimits: LIMITS,
    },
  ],
} satisfies UsageLimitSourceSnapshot;

describe("turn usage reminder", () => {
  it("presents both pools with UTC resets, unknowns, exhausted windows and one reading time per provider", () => {
    expect(readTurnUsageSnapshot([NATIVE, { ...NATIVE, enabled: false }], [HUB], NOW)?.text).toBe(
      [
        "Usage: Claude (as of 2026-12-05T08:59Z) work@example.com 5h 100% exhausted@2026-12-05T11:00Z 7d 67%@2026-12-09T14:00Z | account-0000000000000002 7d 67%@2026-12-09T14:00Z",
        "Usage: Codex (as of 2026-12-05T09:00Z) Pro 5h 42%@2026-12-05T11:00Z 7d 67%@2026-12-09T14:00Z | Plus 7d 67%@2026-12-09T14:00Z | spare@example.com ? | spare@example.net 7d 67%@2026-12-09T14:00Z",
      ].join("\n"),
    );
  });

  it.each([
    { state: "missing", limits: { ...LIMITS, windows: [] } },
    { state: "stale", limits: { ...LIMITS, checkedAt: "2026-12-05T08:49:00Z" } },
    { state: "from the future", limits: { ...LIMITS, checkedAt: "2026-12-05T09:11:00Z" } },
    { state: "unavailable", limits: { ...LIMITS, unavailable: { reason: "probeFailed" } } },
  ] as const)("omits a provider whose only reading is $state", ({ limits }) => {
    expect(readTurnUsageSnapshot([{ ...NATIVE, usageLimits: limits }], [], NOW)).toBeUndefined();
  });
});
