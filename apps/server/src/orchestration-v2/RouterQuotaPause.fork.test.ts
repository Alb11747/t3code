import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";

import {
  claudeRouterRefusal,
  ROUTER_WORK_QUOTA_PAUSE,
  routerWorkQuotaPending,
} from "./RouterQuotaPause.fork.ts";

const RESET = "2026-12-08T12:00:00.000Z";
const HOUR = 60 * 60 * 1000;
const run = { id: "run-1", status: "failed", rootNodeId: "node-1" } as never;
const at = DateTime.makeUnsafe(RESET);
const pause = [
  {
    type: "error",
    status: "failed",
    runId: "run-1",
    nodeId: "node-1",
    ordinal: 1,
    id: "item-1",
    updatedAt: at,
    failure: { class: "usage_limit", code: ROUTER_WORK_QUOTA_PAUSE, resetAt: RESET },
  },
] as never;
const thread = { limitRecovery: null, archivedAt: null, settledOverride: null };
const armed = { runId: "run-1", resetAt: RESET, autoResume: true };

describe("routerWorkQuotaPending", () => {
  it.each([
    { name: "waits for recovery to arm", thread, hoursPastReset: 1, pending: true },
    {
      name: "waits on armed recovery",
      thread: { ...thread, limitRecovery: armed },
      hoursPastReset: 30,
      pending: true,
    },
    // Recovery never arms these, so the parent's task must end with the failure.
    { name: "ends once recovery can no longer arm", thread, hoursPastReset: 25, pending: false },
    {
      name: "ends for an archived child",
      thread: { ...thread, archivedAt: at },
      hoursPastReset: 0,
      pending: false,
    },
    {
      name: "ends for a settled child",
      thread: { ...thread, settledOverride: "settled" },
      hoursPastReset: 0,
      pending: false,
    },
    {
      name: "ends when recovery was disabled",
      thread: { ...thread, limitRecovery: { ...armed, autoResume: false } },
      hoursPastReset: 0,
      pending: false,
    },
  ] as const)("$name", ({ thread, hoursPastReset, pending }) => {
    expect(
      routerWorkQuotaPending(
        run,
        thread as never,
        pause,
        Date.parse(RESET) + hoursPastReset * HOUR,
      ),
    ).toBe(pending);
  });
});

it.each([
  ["claudeAgent", ROUTER_WORK_QUOTA_PAUSE, RESET, true],
  ["claudeAgent", "quota_admission_limited", RESET, true],
  ["claudeAgent", "keep_warm_paused", RESET, true],
  // Recovery cannot resume a refusal that names no reset, so its siblings still wait.
  ["claudeAgent", "quota_admission_limited", null, false],
  ["claudeAgent", "api_error_429", RESET, false],
  ["codex", "quota_admission_limited", RESET, false],
] as const)("proves a router refusal of a %s request from %s, reset %s: %s", (...scenario) => {
  const [driver, code, resetAt, proven] = scenario;
  const failure = { class: "usage_limit", code, resetAt };
  const event = { type: "turn.terminal", status: "failed", driver, failure };
  expect(claudeRouterRefusal(event as never)).toBe(proven);
});
