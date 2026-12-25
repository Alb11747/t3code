import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { describe, expect, it } from "vite-plus/test";
import {
  type LimitAccount,
  canConfigureCodexFunding,
  canOfferCodexCredits,
  collectLimitAccounts,
  collectLimitPools,
  collectProviderUsageLimits,
  groupHttpQuotaWindows,
  resetCountdown,
  resolveNewThreadModelSelection,
} from "./usageLimits.ts";
import { collectLimitNotices, formatCodexExpectedReset } from "./usageLimitsCopy.ts";
const checkedNow = "2026-09-03T12:00:00.000Z";
const now = Date.parse(checkedNow);

const window = {
  id: "five_hour",
  kind: "session",
  label: "Session",
  usedPercent: 40,
  windowDurationMins: 300,
  resetsAt: "2026-09-03T14:00:00.000Z",
} as const;

function provider(overrides: Partial<ServerProvider>): ServerProvider {
  return {
    instanceId: ProviderInstanceId.make("codex"),
    driver: ProviderDriverKind.make("codex"),
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-09-03T11:00:00.000Z",
    models: [],
    slashCommands: [],
    skills: [],
    ...overrides,
  };
}

it("shows funding settings only for a Codex thread with a funding policy", () => {
  expect(canConfigureCodexFunding(ProviderDriverKind.make("codex"), "inherit")).toBe(true);
  expect(canConfigureCodexFunding(ProviderDriverKind.make("codex"), undefined)).toBe(false);
  for (const driver of ["claudeAgent", "cursor"] as const) {
    expect(canConfigureCodexFunding(ProviderDriverKind.make(driver), "inherit")).toBe(false);
  }
});

it("offers paid Codex credits only when unpaused and credits may be available", () => {
  const limits = { checkedAt: "2026-09-03T11:00:00.000Z", windows: [] };
  const usage = (hasCredits: boolean, unlimited: boolean, balance: number) => ({
    ...limits,
    usageCredits: { hasCredits, unlimited, balance },
  });
  const empty = provider({ usageLimits: usage(false, false, 0) });
  const unlimited = provider({ usageLimits: usage(true, true, 0) });
  expect(canOfferCodexCredits(true, unlimited, null, [])).toBe(false);
  expect(canOfferCodexCredits(false, undefined, null, [])).toBe(true);
  expect(canOfferCodexCredits(false, empty, null, [])).toBe(false);
  expect(canOfferCodexCredits(false, unlimited, null, [])).toBe(true);

  const endpoint = "https://example.test";
  const routed = { ...unlimited, auth: { ...unlimited.auth, endpoint } };
  const account = { id: "account", driver: routed.driver, usageLimits: usage(true, false, 0) };
  const hub = {
    id: UsageLimitSourceId.make("hub"),
    kind: "cliproxy" as const,
    label: "Hub",
    origin: endpoint,
    checkedAt: limits.checkedAt,
    accounts: [account],
  };
  expect(canOfferCodexCredits(false, routed, null, [hub])).toBe(false);
  expect(canOfferCodexCredits(false, routed, null, [{ ...hub, unreadProviders: ["codex"] }])).toBe(
    true,
  );
  expect(
    canOfferCodexCredits(false, routed, null, [
      {
        ...hub,
        accounts: [account, { ...account, id: "backup", usageLimits: usage(true, false, 1) }],
      },
    ]),
  ).toBe(true);
});

it("shows shorter HTTP quota windows first within each group", () => {
  const geminiWeekly = {
    id: "gemini-7d",
    kind: "weekly",
    label: "Gemini · Weekly",
    usedPercent: 10,
  } as const;
  const geminiSession = {
    id: "gemini-5h",
    kind: "session",
    label: "Gemini · Five hour",
    usedPercent: 0,
  } as const;
  const claudeWeekly = { ...geminiWeekly, id: "claude-7d", label: "Claude and GPT · Weekly" };
  const claudeSession = { ...geminiSession, id: "claude-5h", label: "Claude and GPT · Five hour" };
  const groups = groupHttpQuotaWindows([geminiWeekly, claudeSession, geminiSession, claudeWeekly]);

  expect(groups.map(([group, rows]) => [group, rows.map((row) => row.id)])).toEqual([
    ["Gemini", ["gemini-5h", "gemini-7d"]],
    ["Claude and GPT", ["claude-5h", "claude-7d"]],
  ]);
});

it("shows a full window's countdown only when a future reset is known", () => {
  const full = { ...window, usedPercent: 0 };
  const expired = { ...window, resetsAt: "2026-09-03T11:00:00.000Z" };
  expect(resetCountdown({ ...full, resetsAt: expired.resetsAt }, now)).toBeNull();
  expect(resetCountdown(full, now)).toEqual({ kind: "in", ms: 7_200_000 });
  expect(resetCountdown(expired, now)).toEqual({ kind: "now" });
});
it("leaves a lapsed account out of usage displays but still reports other failed reads", () => {
  const driver = ProviderDriverKind.make("claudeAgent");
  const usageLimits = {
    checkedAt: checkedNow,
    windows: [],
    unavailable: { reason: "probeFailed" as const, message: "HTTP 429" },
  };
  const source = {
    id: UsageLimitSourceId.make("hub"),
    kind: "cliproxy" as const,
    label: "Hub",
    endpoint: "https://hub.test",
    origin: "https://hub.test",
    checkedAt: checkedNow,
    accounts: [
      {
        id: "a",
        driver,
        email: "lapsed@example.com",
        subscriptionLapsed: true as const,
        usageLimits,
      },
      { id: "b", driver, email: "live@example.com", usageLimits },
    ],
  };
  const claude = provider({
    instanceId: ProviderInstanceId.make("claude"),
    driver,
    auth: { status: "authenticated", endpoint: "https://hub.test" },
  });
  // Another machine read the hub before the lapse, or runs a server that cannot mark it.
  const olderReading = {
    ...source,
    accounts: [
      {
        id: "a",
        driver,
        email: "lapsed@example.com",
        usageLimits: { checkedAt: "2026-09-03T11:00:00.000Z", windows: [window] },
      },
    ],
  };
  const presentations = new Map(
    [source, olderReading].map((hub, index) => [
      EnvironmentId.make(`env-${index}`),
      {
        entry: { target: { label: `Env ${index}` } },
        serverConfig: { providers: [], usageLimitSources: [hub] },
      },
    ]),
  );
  expect(collectLimitAccounts(presentations)).toEqual([]);
  expect(collectLimitNotices(presentations)).toEqual(["Env 0 · Hub · live@example.com: HTTP 429"]);
  expect(
    collectProviderUsageLimits(claude.instanceId, [claude], [source], now)?.accounts.flatMap(
      (account) => account.email ?? [],
    ),
  ).toEqual(["live@example.com"]);
});

describe("new thread model fallback", () => {
  const selection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.1-sol" };
  const fallback = { instanceId: ProviderInstanceId.make("claude"), model: "claude-fable-5-1" };

  const available = provider({
    instanceId: fallback.instanceId,
    driver: ProviderDriverKind.make("claudeAgent"),
  });

  const settings = {
    ...DEFAULT_SERVER_SETTINGS,
    providerInstances: {
      [fallback.instanceId]: { driver: available.driver, enabled: true, config: {} },
    },
  };

  it.each(["session", "weekly"] as const)(
    "keeps the default Codex model with a bare full %s bar",
    (kind) => {
      expect(
        resolveNewThreadModelSelection({
          defaultSelection: selection,
          fallbackSelection: fallback,
          now,
          providers: [
            provider({
              usageLimits: {
                checkedAt: checkedNow,
                windows: [{ ...window, kind, usedPercent: 100 }],
              },
            }),
            available,
          ],
          settings,
        }).selection,
      ).toEqual(selection);
    },
  );
});
describe("pools", () => {
  const checkedAt = "2026-09-03T11:00:00.000Z";
  const weekly = {
    id: "seven_day",
    kind: "weekly",
    label: "Weekly",
    windowDurationMins: 7 * 24 * 60,
    resetsAt: "2026-09-06T12:00:00.000Z",
  } as const;
  const claude = ProviderDriverKind.make("claudeAgent");
  const source = {
    id: UsageLimitSourceId.make("hub"),
    kind: "cliproxy" as const,
    label: "hub",
    checkedAt,
  };
  const laptop = { entry: { target: { label: "Laptop" } } };

  it.each(["2026-10-01T00:00:00.000Z", undefined])(
    "uses the freshest hub subscription end, including removal (%s)",
    (subscriptionEndsAt) => {
      const snapshot = (checkedAt: string, subscriptionEndsAt: string | undefined) => ({
        ...laptop,
        serverConfig: {
          providers: [],
          usageLimitSources: [
            {
              ...source,
              accounts: [
                {
                  id: "claude.json",
                  driver: claude,
                  email: "same@example.com",
                  subscriptionEndsAt,
                  usageLimits: { checkedAt, windows: [window] },
                },
              ],
            },
          ],
        },
      });
      const stale = snapshot(checkedAt, "2026-09-30T00:00:00.000Z");
      const fresh = snapshot("2026-09-03T11:30:00.000Z", subscriptionEndsAt);
      for (const reports of [
        [stale, fresh],
        [fresh, stale],
      ]) {
        const accounts = collectLimitAccounts(
          new Map(reports.map((report, index) => [EnvironmentId.make(`env-${index}`), report])),
        );
        expect(accounts).toHaveLength(1);
        expect(accounts[0]?.subscriptionEndsAt).toBe(subscriptionEndsAt);
      }
    },
  );

  it("uses the freshest reported plan even when the newest quota has no plan", () => {
    const snapshot = (label: string | undefined, checkedAt: string, usedPercent: number) =>
      provider({
        driver: claude,
        checkedAt,
        auth: {
          status: "authenticated",
          email: "same@example.com",
          label,
          planObservedAt: checkedAt,
        },
        usageLimits: { checkedAt, windows: [{ ...window, usedPercent }] },
      });
    const stale = snapshot("Claude Team Subscription", checkedAt, 40);
    const fresh = snapshot("Claude Max Subscription", "2026-09-03T11:30:00.000Z", 7);
    const newest = snapshot(undefined, "2026-09-03T12:00:00.000Z", 5);
    for (const [reports, plan, usedPercent] of [
      [[stale, fresh], "Claude Max Subscription", 7],
      [[stale, newest], "Claude Team Subscription", 5],
      [[stale, fresh, newest], "Claude Max Subscription", 5],
    ] as const) {
      for (const order of reports.length === 2
        ? [reports, reports.toReversed()]
        : [
            [stale, fresh, newest],
            [stale, newest, fresh],
            [fresh, stale, newest],
            [fresh, newest, stale],
            [newest, stale, fresh],
            [newest, fresh, stale],
          ]) {
        const accounts = collectLimitAccounts(
          new Map(
            order.map((entry, index) => [
              EnvironmentId.make(`env-${index}`),
              { ...laptop, serverConfig: { providers: [entry] } },
            ]),
          ),
        );
        expect(accounts).toHaveLength(1);
        expect(accounts[0]?.plan).toBe(plan);
        expect(accounts[0]?.limits.windows[0]?.usedPercent).toBe(usedPercent);
      }
    }
  });

  it("weights session and weekly quotas, resets and pace for native and hub Claude plans", () => {
    const [pool] = collectLimitPools(
      collectLimitAccounts(
        new Map([
          [
            EnvironmentId.make("env-a"),
            {
              ...laptop,
              serverConfig: {
                providers: [
                  provider({
                    instanceId: ProviderInstanceId.make("claude"),
                    driver: ProviderDriverKind.make("claudeAgent"),
                    auth: {
                      status: "authenticated",
                      email: "b@example.com",
                      label: "Claude Max Subscription",
                    },
                    usageLimits: {
                      checkedAt,
                      windows: [
                        { ...window, usedPercent: 5 },
                        { ...weekly, usedPercent: 1 },
                      ],
                    },
                  }),
                ],
                usageLimitSources: [
                  {
                    ...source,
                    accounts: [
                      { id: "a", plan: "Claude Pro", session: 51, week: 89 },
                      { id: "b", plan: "Claude Max 5x", session: 5, week: 1 },
                      { id: "c", plan: undefined, session: 0, week: 57 },
                      { id: "d", plan: "Pro", session: 5, week: 14 },
                    ].map(({ id, plan, session, week }) => ({
                      id,
                      email: `${id}@example.com`,
                      driver: ProviderDriverKind.make("claudeAgent"),
                      plan,
                      ...(plan && { planObservedAt: "2026-09-03T11:30:00.000Z" }),
                      usageLimits: {
                        checkedAt: "2026-09-03T11:30:00.000Z",
                        windows: [
                          { ...window, usedPercent: session },
                          { ...weekly, usedPercent: week, resetsAt: "2026-09-08T12:00:00.000Z" },
                          ...(id === "b"
                            ? [{ ...weekly, id: "seven_day_fable", usedPercent: 1 }]
                            : []),
                        ],
                      },
                    })),
                  },
                ],
              },
            },
          ],
        ]),
      ),
      now,
    );

    const [session, allModels, fable] = pool!.windows;
    expect(session?.remainingPercent).toBe(90);
    expect(allModels?.remainingPercent).toBe(79);
    expect(session?.pace).toBe("under");
    expect(allModels?.pace).toBe("under");
    expect(session?.resets[0]?.restoresPercent).toBe(6);
    expect(allModels?.resets[0]?.restoresPercent).toBe(11);
    expect(session?.hasUnknownCapacity).toBe(true);
    expect(session?.members.map(({ weight }) => weight)).toEqual([1, 5, 1, 1]);
    expect(fable?.remainingPercent).toBe(99);
    expect(fable?.members.map(({ weight }) => weight)).toEqual([5]);
    expect(fable?.hasEstimatedCapacity).toBe(false);
  });

  it.each([
    {
      name: "newer Max is separate from the old Max 20x plan",
      nativeType: "claude_max_20x_subscription",
      nativeLabel: "Claude Ultra Subscription",
      hubPlan: "Claude Max",
      sessionRemaining: 17,
      weeklyRemaining: 17,
    },
    {
      name: "the native legacy tier and the hub Ultra label agree even when undated",
      nativeNewer: true,
      nativeUndated: true,
      hubUndated: true,
      nativeType: "max20",
      nativeLabel: "Claude Ultra Subscription",
      hubPlan: "Ultra",
      sessionRemaining: 100,
      weeklyRemaining: 9,
      excludesSession: true,
    },
    {
      name: "a legacy Max 20x hub label gets Ultra capacity",
      nativeLabel: "Claude Max Subscription",
      hubPlan: "Claude Max 20x",
      sessionRemaining: 100,
      weeklyRemaining: 9,
      excludesSession: true,
    },
    {
      name: "a raw legacy hub tier gets Ultra capacity",
      nativeLabel: "Claude Max Subscription",
      hubPlan: "default_claude_max_20x",
      sessionRemaining: 100,
      weeklyRemaining: 9,
      excludesSession: true,
    },
    {
      name: "failed native reading with an explicit tier and a usable generic hub reading",
      nativeType: "max5",
      nativeLabel: "Claude Max Subscription",
      nativeFailed: true,
      hubPlan: "Claude Subscription",
      sessionRemaining: 17,
      weeklyRemaining: 17,
    },
    {
      name: "newer native Max beats dated cached hub Pro",
      nativeType: "max",
      nativeLabel: "Claude Max Subscription",
      hubPlan: "Claude Pro",
      cachedHubPlan: true,
      sessionRemaining: 17,
      weeklyRemaining: 17,
    },
    {
      name: "newer native Max beats undated hub Pro",
      nativeType: "max",
      nativeLabel: "Claude Max Subscription",
      hubPlan: "Claude Pro",
      cachedHubPlan: true,
      hubUndated: true,
      sessionRemaining: 17,
      weeklyRemaining: 17,
    },
    {
      name: "conflicting undated plans leave the plan unknown",
      nativeType: "max5",
      nativeLabel: "Claude Max Subscription",
      nativeUndated: true,
      hubPlan: "Claude Pro",
      hubUndated: true,
      sessionRemaining: 50,
      weeklyRemaining: 50,
    },
    {
      name: "missing native reading and failed explicit hub reading",
      nativeType: "max5",
      nativeLabel: "Claude Max Subscription",
      nativeMissing: true,
      hubFailed: true,
      hubPlan: "Claude Max 5x",
      sessionRemaining: 100,
      weeklyRemaining: 100,
    },
  ])("collects the plan independently of quota for $name", (example) => {
    const newer = "2026-09-03T11:30:00.000Z";
    const missing = { checkedAt, windows: [], unavailable: { reason: "probeFailed" as const } };
    const limits = (usedPercent: number, checkedAt: string) => ({
      checkedAt,
      windows: [
        { ...window, usedPercent },
        { ...weekly, usedPercent },
      ],
    });
    const [pool] = collectLimitPools(
      collectLimitAccounts(
        new Map([
          [
            EnvironmentId.make("env-a"),
            {
              ...laptop,
              serverConfig: {
                providers: [
                  provider({
                    instanceId: ProviderInstanceId.make("pro"),
                    driver: claude,
                    auth: { status: "authenticated", label: "Claude Pro Subscription" },
                    usageLimits: limits(0, checkedAt),
                  }),
                  provider({
                    instanceId: ProviderInstanceId.make("other"),
                    driver: claude,
                    checkedAt: example.nativeNewer ? newer : checkedAt,
                    auth: {
                      status: "authenticated",
                      email: "account@example.com",
                      label: example.nativeLabel,
                      ...(example.nativeType && { type: example.nativeType }),
                      ...(example.nativeUndated
                        ? {}
                        : {
                            planObservedAt:
                              example.nativeNewer || example.cachedHubPlan ? newer : checkedAt,
                          }),
                    },
                    usageLimits: example.nativeMissing
                      ? undefined
                      : example.nativeFailed
                        ? missing
                        : limits(
                            example.nativeNewer ? 100 : 40,
                            example.nativeNewer ? newer : checkedAt,
                          ),
                  }),
                ],
                usageLimitSources: [
                  {
                    ...source,
                    accounts: [
                      {
                        id: "other",
                        driver: claude,
                        email: "account@example.com",
                        plan: example.hubPlan,
                        ...(example.hubUndated
                          ? {}
                          : {
                              planObservedAt: example.cachedHubPlan
                                ? "2026-09-03T11:20:00.000Z"
                                : example.nativeNewer
                                  ? checkedAt
                                  : newer,
                            }),
                        usageLimits: example.hubFailed
                          ? missing
                          : limits(
                              example.nativeNewer ? 40 : 100,
                              example.cachedHubPlan
                                ? "2026-09-03T11:45:00.000Z"
                                : example.nativeNewer
                                  ? checkedAt
                                  : newer,
                            ),
                      },
                    ],
                  },
                ],
              },
            },
          ],
        ]),
      ),
      now,
    );
    const standard = pool?.windows.filter((window) => !window.scopedAccount);
    expect(standard?.map((window) => window.remainingPercent)).toEqual([
      example.sessionRemaining,
      example.weeklyRemaining,
    ]);
    if (example.excludesSession) {
      const [session, allModels] = standard!;
      expect(session?.columns).toHaveLength(1);
      expect(pool?.windows.find((window) => window.scopedAccount)).toMatchObject({
        remainingPercent: 0,
        columns: [{ window: { usedPercent: 100 } }],
        hasUnknownCapacity: false,
      });
      expect(session?.hasUnknownCapacity).toBe(false);
      expect(allModels?.hasUnknownCapacity).toBe(false);
      expect(allModels?.members.map(({ weight }) => weight).sort((a, b) => a - b)).toEqual([1, 10]);
    }
    expect(pool?.accounts).toHaveLength(example.nativeMissing && example.hubFailed ? 1 : 2);
  });

  it("keeps individual reported caps and a shared weekly window in an Ultra-only pool", () => {
    const account: LimitAccount = {
      key: "ultra",
      driver: claude,
      plan: "Claude Ultra",
      displayName: null,
      email: undefined,
      accentColor: undefined,
      environments: [],
      sourceLabel: null,
      redeem: null,
      limits: { checkedAt, windows: [window, { ...weekly, usedPercent: 20 }] },
    };
    const second = {
      ...account,
      key: "legacy",
      plan: "Claude Max 20x",
      limits: {
        checkedAt,
        windows: [
          { ...window, usedPercent: 65 },
          { ...weekly, usedPercent: 40 },
        ],
      },
    };
    const [pool] = collectLimitPools([account, second], now);
    const caps = pool?.windows.filter((window) => window.kind === "session") ?? [];
    expect(new Set(caps.map(({ id }) => id)).size).toBe(2);
    expect(caps).toMatchObject([
      {
        scopedAccount: { key: "legacy" },
        remainingPercent: 35,
        resets: [{ at: Date.parse(window.resetsAt) }],
      },
      {
        scopedAccount: { key: "ultra" },
        remainingPercent: 60,
        resets: [{ at: Date.parse(window.resetsAt) }],
      },
    ]);
    expect(
      pool?.windows.find(({ kind }) => kind === "weekly")?.members.map(({ weight }) => weight),
    ).toEqual([10, 10]);
    expect(collectLimitPools([{ ...account, limits: { checkedAt, windows: [] } }], now)).toEqual(
      [],
    );
  });

  it("uses Ultra's weekly multiplier and marks mixed model-specific ratios as estimates", () => {
    const [pool] = collectLimitPools(
      ["Claude Max Subscription", "Claude Ultra Subscription"].map((plan, index) => ({
        key: plan,
        driver: ProviderDriverKind.make("claudeAgent"),
        plan,
        displayName: null,
        email: undefined,
        accentColor: undefined,
        environments: [],
        sourceLabel: null,
        redeem: null,
        limits: {
          checkedAt,
          windows: [
            { ...weekly, usedPercent: index * 100 },
            { ...weekly, id: "seven_day_fable", usedPercent: index * 100 },
          ],
        },
      })),
      now,
    );

    const [allModels, fable] = pool!.windows;
    expect(pool?.windows.map(({ kind }) => kind)).toEqual(["weekly", "weekly"]);
    expect(allModels?.remainingPercent).toBe(33);
    expect(allModels?.hasEstimatedCapacity).toBe(false);
    expect(fable?.remainingPercent).toBe(33);
    expect(fable?.hasEstimatedCapacity).toBe(true);
  });
});
describe("expected Codex reset copy", () => {
  it("shows the viewer's local time for an exact reset and translates its window label", () => {
    const expected_at = "2026-12-09T02:00:00.000Z";
    const local = new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeStyle: "short" });
    expect(
      formatCodexExpectedReset({ expected_at, window: "5h", source: "fixture" }, "en-US"),
    ).toBe(
      `Expected reset ${local.format(Date.parse(expected_at))} (${local.resolvedOptions().timeZone}) · 5-hour window`,
    );
  });

  it("keeps a dated reset on the announced calendar day and timezone", () => {
    expect(
      formatCodexExpectedReset(
        {
          expected_at: "2026-12-09T07:59:59.000Z",
          date: "2026-12-08",
          timezone: "America/Los_Angeles",
          window: "7d",
          source: "fixture",
        },
        "en-US",
      ),
    ).toBe("Expected reset Dec 8, 2026 (America/Los_Angeles) · Weekly window");
  });
});
