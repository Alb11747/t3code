import { describe, expect, it } from "@effect/vitest";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type {
  ServerProviderUsageLimits,
  UsageLimitSourceSnapshot,
} from "@t3tools/contracts/providerUsageLimits";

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

const ANTIGRAVITY = {
  ...NATIVE,
  instanceId: ProviderInstanceId.make("antigravity"),
  driver: ProviderDriverKind.make("antigravity"),
  displayName: "Agy",
  usageLimits: {
    ...LIMITS,
    windows: [
      { id: "gemini-5h", label: "Session", kind: "session", usedPercent: 0 },
      { ...WEEK, id: "gemini-weekly", usedPercent: 95.5732357501983643 },
      { ...WEEK, id: "3p-weekly", label: "Claude and GPT weekly", usedPercent: 100 },
    ],
  },
} as const;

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
  quotaAccounts: [
    {
      id: "agy-copy",
      label: "Antigravity",
      providerInstanceId: ANTIGRAVITY.instanceId,
      readAt: "2026-12-05T04:00:00Z",
      windows: [{ ...WEEK, id: "gemini-7d", label: "Gemini · Weekly", usedPercent: 20 }],
    },
  ],
} satisfies UsageLimitSourceSnapshot;

describe("turn usage reminder", () => {
  it("presents every pool with the share left, UTC resets, unknowns, exhausted windows and one reading time per provider", () => {
    const snapshot = readTurnUsageSnapshot(
      [NATIVE, { ...NATIVE, enabled: false }, ANTIGRAVITY],
      [HUB],
      NOW,
    );
    expect(snapshot?.text).toBe(
      [
        "Usage: Claude (as of 2026-12-05T08:59Z) work@example.com 5h 0% left exhausted@2026-12-05T11:00Z 7d 33% left@2026-12-09T14:00Z | account-0000000000000002 7d 33% left@2026-12-09T14:00Z",
        "Usage: Codex (as of 2026-12-05T09:00Z) Pro 5h 58% left@2026-12-05T11:00Z 7d 33% left@2026-12-09T14:00Z | Plus 7d 33% left@2026-12-09T14:00Z | spare@example.com ? | spare@example.net 7d 33% left@2026-12-09T14:00Z",
        "Usage: Antigravity (as of 2026-12-05T09:00Z) Agy Gemini 5h 100% left 7d 4% left@2026-12-09T14:00Z | Agy Claude and GPT 7d 0% left exhausted@2026-12-09T14:00Z",
      ].join("\n"),
    );
    // Change tracking compares the unrounded percent used, per pool.
    const tracked = [...(snapshot?.windows ?? [])].filter(([key]) => key.includes("antigravity"));
    expect(tracked.map(([, { usedPercent }]) => usedPercent)).toEqual([
      0, 95.5732357501983643, 100,
    ]);
  });

  it.each([
    { state: "missing", limits: { ...LIMITS, windows: [] } },
    { state: "stale", limits: { ...LIMITS, checkedAt: "2026-12-05T08:49:00Z" } },
    { state: "from the future", limits: { ...LIMITS, checkedAt: "2026-12-05T09:11:00Z" } },
    { state: "unavailable", limits: { ...LIMITS, unavailable: { reason: "probeFailed" } } },
  ] as const)("omits a provider whose only reading is $state", ({ limits }) => {
    expect(readTurnUsageSnapshot([{ ...NATIVE, usageLimits: limits }], [], NOW)).toBeUndefined();
  });

  const FAILED = { ...LIMITS, windows: [], unavailable: { reason: "probeFailed" } } as const;
  const COPY = {
    ...HUB,
    accounts: [],
    quotaAccounts: [
      {
        ...HUB.quotaAccounts[0]!,
        readAt: "2026-12-05T09:05:00Z",
        windows: [
          { ...WEEK, id: "gemini-7d", label: "Gemini · Weekly", usedPercent: 60 },
          { ...WEEK, id: "claude_gpt-7d", label: "Claude and GPT · Weekly", usedPercent: 100 },
        ],
      },
    ],
  };
  it.each([
    {
      state: "a source's copy once when its own read failed",
      limits: FAILED,
      sources: [COPY],
      text: "Usage: Antigravity (as of 2026-12-05T09:05Z) Antigravity Gemini 7d 40% left@2026-12-09T14:00Z | Antigravity Claude and GPT 7d 0% left exhausted@2026-12-09T14:00Z",
    },
    {
      state: "an old reading as unknown",
      limits: { ...ANTIGRAVITY.usageLimits, checkedAt: "2026-12-05T08:49:00Z" },
      sources: [],
      text: "Usage: Antigravity Agy Gemini ? | Agy Claude and GPT ?",
    },
    {
      state: "a failed reading as unknown",
      limits: FAILED,
      sources: [],
      text: "Usage: Antigravity Agy ?",
    },
    {
      state: "nothing for a sign-in without a quota",
      limits: { ...LIMITS, windows: [], unavailable: { reason: "unsupported" } },
      sources: [],
      text: undefined,
    },
    { state: "nothing before its first reading", limits: undefined, sources: [], text: undefined },
  ] as const)("shows for Antigravity $state", ({ limits, sources, text }) => {
    const provider = {
      ...ANTIGRAVITY,
      auth: { status: "authenticated", type: "apiKey" } as const,
      usageLimits: limits,
    };
    expect(readTurnUsageSnapshot([provider], sources, NOW)?.text).toBe(text);
  });
});

it("counts a direct login and its hub copy once using the freshest reading", () => {
  const direct = {
    ...NATIVE,
    driver: CLAUDE,
    auth: { ...NATIVE.auth, email: "WORK@example.com" },
    usageLimits: { ...LIMITS, checkedAt: "2026-12-05T09:05:00Z" },
  };
  const source = { ...HUB, accounts: [HUB.accounts[0]!] };
  const snapshot = readTurnUsageSnapshot([direct], [source], NOW);
  expect(snapshot?.text).toContain("58% left");
  expect(snapshot?.text).not.toContain("exhausted");
  const otherWorkspace = {
    ...source,
    accounts: [{ ...source.accounts[0]!, workspaceId: "second" }],
  };
  const separate = readTurnUsageSnapshot(
    [{ ...direct, auth: { ...direct.auth, workspaceId: "first" } }],
    [otherWorkspace],
    NOW,
  );
  expect(separate?.windows.size).toBe(4);
  const unavailable = { ...direct, usageLimits: { ...direct.usageLimits, windows: [] } };
  expect(readTurnUsageSnapshot([unavailable], [source], NOW)?.text).toContain("exhausted");
  expect(snapshot?.windows.size).toBe(2);
});
