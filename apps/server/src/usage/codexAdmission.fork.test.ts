import type {
  ServerProviderUsageLimits,
  ServerProviderUsageWindow,
} from "@t3tools/contracts/providerUsageLimits";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";
import { codexRateLimitsToLimits } from "../provider/codexUsageLimits.ts";
import {
  acceptCodexDrainProbe,
  activeCodexDrains,
  acceptCodexProbe,
  acceptCodexRejection,
  codexAdmissionVerdict,
  codexDispatchRejectionId,
  codexPaidFallback,
  emptyCodexAdmission,
  type CodexAdmissionState,
  type CodexDrainEvidence,
} from "./codexAdmission.fork.ts";

const time = Date.parse("2026-12-06T06:00:00Z");
const minute = 60_000;
const hour = 60 * minute;
const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
const row = (
  kind: ServerProviderUsageWindow["kind"] = "weekly",
  usedPercent = 100,
  reset: number | null = hour,
  id: string = kind,
): ServerProviderUsageWindow => ({
  id,
  kind,
  usedPercent,
  label: kind,
  ...(reset === null ? {} : { resetsAt: iso(time + reset) }),
});
const credit = (balance?: number, hasCredits = true, unlimited = false) => ({
  hasCredits,
  unlimited,
  ...(balance === undefined ? {} : { balance }),
});
type State = CodexAdmissionState & { readonly drainEvidence?: CodexDrainEvidence };
const start = (): State => emptyCodexAdmission("login");
function read(
  state: State,
  offset: number,
  windows: readonly ServerProviderUsageWindow[],
  evidence: Partial<ServerProviderUsageLimits> = {},
  verified = true,
  requestedOffset = offset,
): State {
  const probe = {
    requestedAt: time + requestedOffset,
    observedAt: time + offset,
    limits: { checkedAt: iso(time + offset), planType: "plus", windows, ...evidence },
    verified,
  };
  const drainEvidence = acceptCodexDrainProbe(state.drainEvidence ?? new Map(), probe);
  return {
    ...acceptCodexProbe(state, probe, activeCodexDrains(drainEvidence, time + offset)),
    drainEvidence,
  };
}
const check = (state: State, after = 0, planOnly = true) =>
  codexAdmissionVerdict(
    state,
    time + after,
    planOnly,
    activeCodexDrains(state.drainEvidence ?? new Map(), time + after).values(),
  );
const failed = { unavailable: { reason: "probeFailed" } } as const;
const flag = { rateLimitReached: true } as const;

describe("Codex admission blockers", () => {
  it.each(["session", "weekly", "monthly"] as const)(
    "first full %s bar admits in both modes",
    (kind) => {
      const state = read(start(), 0, [row(kind)]);
      expect(check(state)).toEqual({ status: "available" });
      expect(check(state, 0, false)).toEqual({ status: "available" });
    },
  );

  it.each([19, 21])("keeps a full window latched even when its next balance is %s", (balance) => {
    const initial = read(start(), 0, [row("weekly", 99)], { usageCredits: credit(20) });
    const draining = read(initial, 30_000, [row()], { usageCredits: credit(19) });
    expect(check(draining, 30_000)).toEqual({
      status: "limited",
      until: time + hour,
    });
    expect(check(draining, 30_000, false).status).toBe("available");
    expect(
      check(read(draining, 60_000, [row()], { usageCredits: credit(balance) }), 60_000).status,
    ).toBe("limited");
  });

  it("keeps the anchored reset until a fresh verified refill and drops the old baseline", () => {
    const initial = read(start(), 0, [row()], { usageCredits: credit(20) });
    const drain = read(initial, 30_000, [row()], { usageCredits: credit(19) });
    const staleRefills = [
      read(drain, minute, [row("weekly", 0)], {}, false),
      read(drain, minute, [row("weekly", 0)], {}, true, 30_000),
      read(drain, minute, [row("weekly", 0, hour - minute - 1)]),
      read(drain, minute, [row("weekly", 0, null)]),
      read(drain, minute, [row("session", 0)]),
      read(drain, minute, [row("weekly", 100, 2 * hour)]),
    ];
    for (const stillLatched of staleRefills) {
      expect(check(stillLatched, minute)).toEqual({ status: "limited", until: time + hour });
    }
    const refill = read(drain, minute, [row("weekly", 0, hour - minute)]);
    expect(check(refill, minute).status).toBe("available");
    expect(
      check(read(refill, minute + 1, [row()], { usageCredits: credit(18) }), minute + 1).status,
    ).toBe("available");
  });

  it("breaks a potential sample pair on a verified reading without a balance", () => {
    const initial = read(start(), 0, [row()], { usageCredits: credit(20) });
    const withoutBalance = read(initial, 1, [row()], { usageCredits: credit() });
    const newSample = read(withoutBalance, 2, [row()], { usageCredits: credit(19) });
    expect(check(newSample, 2).status).toBe("available");
    expect(check(read(newSample, 3, [row()], { usageCredits: credit(18) }), 3).status).toBe(
      "limited",
    );
  });

  it("expires a drain at its deadline and leaves it in force during an earlier timeout", () => {
    const initial = read(start(), 0, [row()], { usageCredits: credit(20) });
    const draining = read(initial, 30_000, [row()], { usageCredits: credit(19) });
    const down = read(draining, 90_000, [], failed);
    expect(check(down, hour - 1).status).toBe("limited");
    expect(check(down, hour).status).toBe("unknown");
    expect(check(read(down, hour + 1, [], failed), hour + 1).status).toBe("unknown");
    expect(check(draining, hour).status).toBe("available");
  });

  it.each([
    [60_000, 120_000, "limited"],
    [60_001, 120_000, "available"],
    [60_000, 120_001, "available"],
  ] as const)("compares raw reset drift of %s and request gap of %s", (drift, gap, status) => {
    const a = read(start(), 0, [row()], { usageCredits: credit(20) });
    expect(
      check(read(a, gap, [row("weekly", 100, hour + drift)], { usageCredits: credit(19) }), gap)
        .status,
    ).toBe(status);
  });

  it("ignores a superseded middle sample even after its reset", () => {
    const current = read(start(), 0, [row()], { usageCredits: credit(20) });
    const stale = read(current, 10_000, [row("weekly", 100, 5_000)], { usageCredits: credit(19) });
    const latest = read(stale, 20_000, [row()], { usageCredits: credit(18) });
    expect(check(stale, 10_000).status).toBe("available");
    expect(check(latest, 20_000).status).toBe("limited");
  });

  it("keeps a balance-less refill watermark through sparse and superseded reads", () => {
    const full = read(start(), 0, [row()], { usageCredits: credit(20) });
    const drain = read(full, 1, [row()], { usageCredits: credit(19) });
    const refill = read(drain, 2, [row("weekly", 0, 2 * hour)]);
    const sparse = read(refill, 3, [row("session", 30)]);
    const stale = read(sparse, 4, [row()], { usageCredits: credit(18) });
    expect(check(refill, 2).status).toBe("available");
    expect(check(stale, 4).status).toBe("available");
    const baseline = read(stale, 5, [row("weekly", 100, 2 * hour)], { usageCredits: credit(18) });
    expect(check(baseline, 5).status).toBe("available");
    expect(
      check(read(baseline, 6, [row("weekly", 100, 2 * hour)], { usageCredits: credit(17) }), 6)
        .status,
    ).toBe("limited");
  });

  it("tracks small forward drift without mistaking it for a roll, and never walks backwards", () => {
    const old = read(start(), 0, [row()]);
    const rejection = {
      id: "dispatch",
      observedAt: time,
      plan: "plus",
      kind: "weekly",
      resetsAt: time + hour,
    } as const;
    const blocked = acceptCodexRejection(old, rejection);
    const first = read(blocked, 30_000, [row("weekly", 100, hour + 45_000)], {
      usageCredits: credit(20),
    });
    const second = read(first, 60_000, [row("weekly", 100, hour + 90_000)], {
      usageCredits: credit(19),
    });
    expect(second.rejections.has(rejection.id)).toBe(true);
    expect(check(second, 60_000)).toEqual({ status: "limited", until: time + hour + 90_000 });
    const driftBack = read(old, 1, [row("weekly", 90, hour - 45_000)], {
      usageCredits: credit(20),
    });
    const stale = read(driftBack, 2, [row("weekly", 100, hour - 90_000)], {
      usageCredits: credit(19),
      ...flag,
    });
    // The windowless flag's recheck time is no reset.
    expect(check(stale, 2)).toEqual({
      status: "limited",
      until: time + 2 + 15 * minute,
      resetsAt: null,
    });
    const rollover = read(second, 61_000, [row("weekly", 0, hour + 151_000)]);
    expect(rollover.rejections.size).toBe(0);
    expect(check(rollover, 61_000).status).toBe("available");
  });

  it("gives expired weekly and nonfull session rows an account-level flag in both modes", () => {
    const state = read(start(), 0, [row("weekly", 100, 0), row("session", 25)], flag);
    for (const planOnly of [true, false]) {
      expect(check(state, 15 * minute - 1, planOnly)).toEqual({
        status: "limited",
        until: time + 15 * minute,
        resetsAt: null,
      });
      expect(check(state, 15 * minute, planOnly).status).toBe("available");
    }
    expect(check(read(start(), 0, [row("monthly", 100, hour, "individual")], flag))).toEqual({
      status: "limited",
      until: time + 15 * minute,
      resetsAt: null,
    });
  });

  it("binds to the latest full plan window without extending its deadline at evaluation", () => {
    const state = read(start(), 0, [row("weekly"), row("session", 100, 2 * hour)], flag);
    expect(check(state, 2 * hour - 1)).toEqual({ status: "limited", until: time + 2 * hour });
    expect(check(state, 2 * hour)).toEqual({ status: "available" });
    expect(check(state, 2 * hour + 1)).toEqual({ status: "available" });
  });

  it("clears a flag on a successful unflagged probe, even after a failed one", () => {
    const state = read(start(), 0, [row()], flag);
    const down = read(state, minute, [], failed);
    expect(check(down, minute).status).toBe("limited");
    const cleared = read(down, 2 * minute, [row()], { usageCredits: credit(20) });
    expect(check(cleared, 2 * minute).status).toBe("available");
    expect(check(read(cleared, 3 * minute, [row()]), 3 * minute).status).toBe("available");
  });

  it("records the balance in flagged probes for the next plan-only check", () => {
    const state = read(start(), 0, [row()], { usageCredits: credit(20) });
    const flagged = read(state, 30_000, [row()], { ...flag, usageCredits: credit(19) });
    const unflagged = read(flagged, 119_000, [row()], { usageCredits: credit(18) });
    expect(check(unflagged, 119_000)).toEqual({
      status: "limited",
      until: time + hour,
    });
  });

  it("reports a weekly drain's real reset, never one within the hour", () => {
    const week = 7 * 24 * hour;
    const initial = read(start(), 0, [row("weekly", 99, week)], { usageCredits: credit(20) });
    const draining = read(initial, 30_000, [row("weekly", 100, week)], {
      usageCredits: credit(19),
    });
    const verdict = check(draining, 30_000);
    expect(verdict).toEqual({ status: "limited", until: time + week });
  });

  it("replaces a weekly-bound flag after rollover with the new session deadline", () => {
    const weekly = read(start(), 0, [row("weekly", 100, 4 * hour)], flag);
    const session = read(
      weekly,
      minute,
      [row("weekly", 0, 7 * hour), row("session", 100, 30 * minute)],
      flag,
    );
    expect(check(session, minute)).toEqual({ status: "limited", until: time + 30 * minute });
    expect(check(session, 30 * minute).status).toBe("available");
  });

  it("uses the cap deadline once when the detail also explains the spend-control bit", () => {
    for (const spendControlReached of [false, true]) {
      const state = read(start(), 0, [row(), row("monthly", 100, 10 * minute, "individual")], {
        usageCredits: credit(20),
        spendControlReached,
      });
      const down = read(state, 5 * minute, [], failed);
      expect(check(down, 10 * minute - 1, false)).toEqual({
        status: "limited",
        until: time + 10 * minute,
      });
      expect(check(down, 10 * minute, false).status).toBe("unknown");
      expect(check(down, 1, true).status).toBe("unknown");
    }
    const noReset = read(start(), 0, [row("weekly", 100, null)], { usageCredits: credit(0) });
    expect(check(noReset, 1, false)).toEqual({
      status: "limited",
      until: time + 15 * minute,
      resetsAt: null,
    });
  });

  // Regression: a reset-less limit reported its recheck time as a reset, which made the default
  // wait policy hold as if the reset were minutes away.
  it("reports no reset for a refusal that gave none, and the real one when it did", () => {
    const state = read(start(), 0, [row("weekly", 99)], { usageCredits: credit(20) });
    const refused = acceptCodexRejection(state, { id: "no-reset", observedAt: time });
    expect(check(refused, 1)).toEqual({
      status: "limited",
      until: time + 15 * minute,
      resetsAt: null,
    });
    const dated = acceptCodexRejection(refused, {
      id: "dated",
      observedAt: time,
      resetsAt: time + hour,
    });
    expect(check(dated, 1)).toEqual({ status: "limited", until: time + hour });
  });

  it("keeps a real reset when it, not a reset-less cap, ends the paid blocker", () => {
    const soon = read(start(), 0, [
      row("weekly", 100, 10 * minute),
      row("monthly", 100, null, "individual"),
    ]);
    expect(check(soon, 1, false)).toEqual({ status: "limited", until: time + 10 * minute });
    const later = read(start(), 0, [
      row("weekly", 100, hour),
      row("monthly", 100, null, "individual"),
    ]);
    expect(check(later, 1, false)).toEqual({
      status: "limited",
      until: time + 15 * minute,
      resetsAt: null,
    });
  });

  it("prefers a flag with a real reset over a longer reset-less one", () => {
    const windowless = read(start(), 0, [], flag);
    const dated = read(windowless, minute, [row("session", 100, 10 * minute)], flag);
    expect(check(dated, minute)).toEqual({ status: "limited", until: time + 10 * minute });
  });

  it("clears paid blockers on refill or spend headroom and never on a failed read", () => {
    const state = read(start(), 0, [row()], { usageCredits: credit(0) });
    expect(check(read(state, 1, [row("weekly", 99)]), 1, false).status).toBe("available");
    expect(check(read(state, 1, [], { usageCredits: credit(5) }), 1, false).status).toBe(
      "available",
    );
    expect(check(read(state, 1, [], failed), 1, false).status).toBe("limited");
    expect(
      check(read(start(), 0, [row("monthly", 100, hour, "individual")]), 1, false).status,
    ).toBe("available");
  });

  it.each([
    ["standalone cap bit", { spendControlReached: true, usageCredits: credit(3) }, [], "exhausted"],
    [
      "cap detail",
      { usageCredits: credit(3, true, true) },
      [row("monthly", 100, hour, "individual")],
      "exhausted",
    ],
    ["unlimited", { usageCredits: credit(0, false, true) }, [], "available"],
    [
      "spend headroom",
      { usageCredits: credit(0) },
      [row("monthly", 40, hour, "monthly_spend")],
      "available",
    ],
    ["positive balance", { usageCredits: credit(1, false) }, [], "available"],
    ["zero balance", { usageCredits: credit(0) }, [], "exhausted"],
    ["negative balance", { usageCredits: credit(-1) }, [], "exhausted"],
    ["no credits", { usageCredits: credit(undefined, false) }, [], "exhausted"],
    ["unreported balance with credits", { usageCredits: credit() }, [], "available"],
    ["no credit record", {}, [], "unknown"],
  ] as const)("classifies %s", (_label, evidence, windows, expected) => {
    const limits = { checkedAt: iso(time), windows, ...evidence };
    expect(codexPaidFallback(limits, time).status).toBe(expected);
    const credits = "usageCredits" in evidence ? evidence.usageCredits : undefined;
    const cap = windows[0];
    const probe = codexRateLimitsToLimits({
      checkedAt: iso(time),
      snapshot: {
        primary: { usedPercent: 100, resetsAt: (time + hour) / 1_000 },
        credits: credits
          ? { ...credits, balance: credits.balance === undefined ? null : String(credits.balance) }
          : null,
        ...("spendControlReached" in evidence
          ? { spendControlReached: evidence.spendControlReached }
          : {}),
        ...(cap
          ? {
              individualLimit: {
                remainingPercent: 100 - cap.usedPercent,
                resetsAt: (time + hour) / 1_000,
              },
            }
          : {}),
      },
    });
    expect(codexPaidFallback(probe, time).status).toBe(expected);
  });

  it("keeps scoped rejections across unrelated, sparse and pre-dispatch reads and deduplicates replays", () => {
    const initial = read(start(), 0, [row()]);
    const weekly = {
      id: "turn-1",
      observedAt: time + 30_000,
      kind: "weekly",
      resetsAt: time + hour,
      plan: "plus",
    } as const;
    const account = { ...weekly, id: "turn-2", kind: undefined };
    const before = acceptCodexProbe(initial, {
      requestedAt: time + 10_000,
      observedAt: time + 40_000,
      verified: true,
      limits: {
        checkedAt: iso(time + 40_000),
        windows: [row("weekly", 0, 2 * hour)],
        planType: "plus",
      },
    });
    expect(acceptCodexRejection(before, weekly).rejections.size).toBe(1);
    let state = acceptCodexRejection(acceptCodexRejection(initial, weekly), account);
    state = read(state, 40_000, []);
    state = read(state, 45_000, [row("session", 0, 3 * hour)]);
    expect(state.rejections.size).toBe(2);
    state = read(state, 55_000, [row("weekly", 0, 2 * hour)]);
    expect(check(state, 55_000, false)).toEqual({ status: "limited", until: time + hour });
    expect(state.rejections.size).toBe(1);
    expect(acceptCodexRejection(state, weekly)).toBe(state);
    expect(check(state, hour, false).status).toBe("available");
    expect(
      acceptCodexRejection(
        read(read(initial, 55_000, [row("weekly", 0, 2 * hour)]), 60_000, [], failed),
        weekly,
      ).rejections.size,
    ).toBe(0);
    expect(read(state, 60_000, [row("monthly", 0)], { planType: "free" }).rejections.size).toBe(0);
  });

  it("discards plan samples on upgrade and skips a balance when identity cannot be verified", () => {
    const old = read(start(), 0, [row("monthly")], {
      ...flag,
      planType: "free",
      usageCredits: credit(20),
    });
    const upgraded = read(old, 1, [row("session", 100, 10 * minute)], {
      ...flag,
      usageCredits: credit(19),
    });
    expect(check(upgraded, 1)).toEqual({ status: "limited", until: time + 10 * minute });
    expect(upgraded.windows.has("monthly")).toBe(false);
    const unidentified = read(
      upgraded,
      2,
      [row("session", 100, 10 * minute)],
      { usageCredits: credit(18) },
      false,
    );
    expect(check(unidentified, 2).status).toBe("available");
  });
});

it("accepts a second session reusing an RPC id and deduplicates a replay of that dispatch", () => {
  const dispatch = { runId: "run", attemptId: "attempt-a", providerTurnOrdinal: 1 };
  const second = { ...dispatch, attemptId: "attempt-b" };
  const rejection = (input: typeof dispatch, _rpcId: string) => codexDispatchRejectionId(input);
  const first = acceptCodexRejection(start(), {
    id: rejection(dispatch, "1"),
    observedAt: time,
    resetsAt: time + minute,
  });
  const replacement = acceptCodexRejection(first, {
    id: rejection(second, "1"),
    observedAt: time + minute,
    resetsAt: time + 2 * minute,
  });
  expect(check(replacement, minute).status).toBe("limited");
  expect(
    acceptCodexRejection(replacement, {
      id: rejection(second, "2"),
      observedAt: time + 2 * minute,
    }),
  ).toBe(replacement);
});
