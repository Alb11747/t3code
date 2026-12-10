import { describe, expect, it } from "vite-plus/test";

import { classifyWait, type ClaudeKeepWarmHold } from "./claudeKeepWarm.fork.ts";

const base = {
  releaseAt: "2026-12-10T12:00:00.000Z",
  resetAt: "2026-12-10T15:00:00.000Z",
} as const;

// Router rule stall-or-hold: the kind is the router's; no reason flag or T3-side signal moves it.
describe("classifyWait", () => {
  it.each<[string, ClaudeKeepWarmHold, ReturnType<typeof classifyWait>]>([
    ["a keep_warm row", base, { kind: "stalled", reason: null, accountBlocked: false }],
    [
      "a keep_warm reserve row",
      { ...base, routerReason: "protected_reserve", protectedReserve: true },
      { kind: "stalled", reason: "protected_reserve", accountBlocked: true },
    ],
    [
      "a keep_warm row with a reason this version does not know",
      { ...base, routerReason: "worker_pace" },
      { kind: "stalled", reason: "worker_pace", accountBlocked: false },
    ],
    [
      "a pin row",
      { ...base, kind: "pin", routerReason: "account_bound" },
      { kind: "held", reason: "account_bound", accountBlocked: true },
    ],
    [
      "a pin row with misleading flags",
      { ...base, kind: "pin", waitingForAccount: true, resetUnknown: true },
      { kind: "held", reason: null, accountBlocked: true },
    ],
    [
      "a hold persisted before routerReason",
      { ...base, kind: "pin", reason: "short_cap" },
      { kind: "held", reason: "short_cap", accountBlocked: true },
    ],
    ["a released hold", { ...base, kind: "pin", released: true }, null],
  ])("%s", (_name, hold, expected) => {
    expect(classifyWait(hold)).toEqual(expected);
  });

  it("is null without a hold", () => {
    expect(classifyWait(null)).toBeNull();
    expect(classifyWait(undefined)).toBeNull();
  });
});
