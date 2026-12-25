import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";
import { expect, it } from "vite-plus/test";

import {
  initialRunNowDraft,
  MAX_RELEASE_MS,
  runNowDraftProblems,
  runNowOptions,
  type RunNowDraft,
} from "./runNowOptions.fork.ts";

const NOW = Date.parse("2026-12-24T12:00:00.000Z");
const account = {
  usageLimits: {
    windows: [
      { kind: "session", usedPercent: 40 },
      { kind: "weekly", usedPercent: 82 },
    ],
  },
} as unknown as UsageLimitSourceAccount;

it("sends exactly one end and a usage limit only below 100%", () => {
  const reset = initialRunNowDraft(true, NOW);
  expect(runNowOptions(reset, NOW)).toEqual({ untilReset: true });
  expect(runNowOptions(initialRunNowDraft(false, NOW), NOW)).toEqual({
    expiresAt: "2026-12-24T13:00:00.000Z",
  });
  expect(runNowOptions({ ...reset, until: "time" }, NOW)).toEqual({
    expiresAt: "2026-12-24T16:00:00.000Z",
  });
  expect(
    runNowOptions(
      { ...reset, until: "forever", percent: 90, scope: "overall", priorityFirst: true },
      NOW,
    ),
  ).toEqual({ permanent: true, tier: "priority", maxUsedPercent: 90, scope: "overall" });
});

it("changes a running Run now from its own settings and always sends a tier", () => {
  const overrideUntil = "2026-12-25T19:10:42.000Z";
  const draft = initialRunNowDraft(false, NOW, {
    overrideUntil,
    tier: "priority",
    maxUsedPercent: 90,
    scope: "overall",
  });
  const limit = { maxUsedPercent: 90, scope: "overall" };
  expect(runNowOptions(draft, NOW)).toEqual({
    expiresAt: overrideUntil,
    tier: "priority",
    ...limit,
  });
  expect(runNowOptions({ ...draft, priorityFirst: false }, NOW)).toEqual({
    expiresAt: overrideUntil,
    tier: "full",
    ...limit,
  });
});

it("refuses an end outside the next 7 days and a usage limit the account has passed", () => {
  const draft: RunNowDraft = { ...initialRunNowDraft(true, NOW), until: "time" };
  const problems = (change: Partial<RunNowDraft>) =>
    runNowDraftProblems({ ...draft, ...change }, account, NOW);
  expect(problems({ endsAt: NOW }).badTime).toBe(true);
  expect(problems({ endsAt: NOW + MAX_RELEASE_MS }).badTime).toBe(false);
  expect(problems({ endsAt: NOW + MAX_RELEASE_MS + 1 }).badTime).toBe(true);
  expect(problems({ until: "forever", endsAt: NOW }).badTime).toBe(false);
  // The weekly window is the fuller one.
  expect(problems({ percent: 80 }).alreadyAbove).toBe(true);
  expect(problems({ percent: 85 }).alreadyAbove).toBe(false);
  expect(problems({ percent: 80, scope: "overall" }).alreadyAbove).toBe(false);
});
