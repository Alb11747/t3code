import { EnvironmentId, RunId, RuntimeRequestId } from "@t3tools/contracts/baseSchemas";
import {
  ClaudeKeepWarmActionError,
  type ClaudeKeepWarmActionInput,
  ROUTER_WORK_QUOTA_PAUSE,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import * as Cause from "effect/Cause";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { mSource } from "gt-i18n";
import { expect, it } from "vite-plus/test";

import { makeRunRefusedNow, refusedTurnRelease } from "./limitContinuation.fork.ts";
import { presentThreadShell } from "./models.ts";
import { v2ThreadShell } from "./orchestrationV2TestFixtures.ts";

const resetAt = "2026-06-20T01:00:00.000Z";
const runId = RunId.make("refused");
const requestId = "a32dfe27-7c06-4950-b095-1e231471e385";
const failure = {
  ...v2ThreadShell,
  latestRunId: runId,
  status: "failed",
  lastErrorClass: "usage_limit",
  lastErrorCode: ROUTER_WORK_QUOTA_PAUSE,
  lastError: "Quota admission deferred by the router.",
  usageLimitResetAt: resetAt,
} as const;
const environmentId = EnvironmentId.make("test");
const thread = presentThreadShell(environmentId, failure);

it("offers the native limit cards a release only for a router reserve with a known reset", () => {
  expect(refusedTurnRelease(thread, resetAt, true)).toEqual({
    runId,
    threadId: thread.id,
    resetMs: Date.parse(resetAt),
  });
  expect(refusedTurnRelease(thread, resetAt, false)).toBeNull();
  expect(refusedTurnRelease(thread, "2026-06-21T01:00:00.000Z", true)).toBeNull();
});

it.each([
  ["spent account", { lastError: "Usage limit reached." }],
  ["other failure code", { lastErrorCode: null }],
  ["missing reset, even with a scheduled retry", { usageLimitResetAt: null }],
  ["no failed run", { latestRunId: null }],
  ["already resumed", { status: "running" }],
] as const)("hides Run now for %s", (_name, change) => {
  const shell = presentThreadShell(environmentId, { ...failure, ...change });
  expect(refusedTurnRelease(shell, resetAt, true)).toBeNull();
});

function card() {
  const requests: ClaudeKeepWarmActionInput[] = [];
  const errors: Array<string | null> = [];
  const releases: Array<RunId | null> = [];
  const run = makeRunRefusedNow();
  const target = refusedTurnRelease(thread, resetAt, true)!;
  return {
    requests,
    errors,
    releases,
    press: (refusal?: string, nowMs = target.resetMs - 1) =>
      run({
        target,
        nowMs,
        requestId: () => requestId,
        resolve: mSource,
        setRun: (id) => releases.push(id),
        setError: (message) => errors.push(message),
        release: async (input) => {
          requests.push(input);
          return refusal
            ? AsyncResult.failure(
                Cause.fail(new ClaudeKeepWarmActionError({ threadId: thread.id, detail: refusal })),
              )
            : AsyncResult.success(undefined);
        },
      }),
  };
}

it("sends one release through double taps and a delayed shell update", async () => {
  const { press, requests, releases } = card();
  await Promise.all([press(), press()]);
  await press();
  expect(requests).toEqual([
    { threadId: thread.id, action: "release", untilReset: true, requestId },
  ]);
  expect(releases).toEqual([runId]);
});

it("shows the server's refusal and allows another attempt", async () => {
  const { press, errors, releases } = card();
  await press("No quota left.");
  expect(errors).toEqual([null, "No quota left."]);
  expect(releases).toEqual([runId, null]);
  await press();
  expect(releases.at(-1)).toBe(runId);
  expect(errors.at(-1)).toBeNull();
});

it("ignores a stale tap at the reset", async () => {
  const { press, requests } = card();
  await press(undefined, Date.parse(resetAt));
  expect(requests).toEqual([]);
});

it("blocks release for a pending approval or answer, except nonblocking requests", () => {
  const request = {
    id: RuntimeRequestId.make("request"),
    kind: "user_input" as const,
    createdAt: failure.updatedAt,
  };
  const cardFor = (blocking: boolean) =>
    presentThreadShell(environmentId, {
      ...failure,
      pendingRuntimeRequest: { ...request, blocking },
    });
  expect(refusedTurnRelease(cardFor(true), resetAt, true)).toBeNull();
  expect(refusedTurnRelease(cardFor(false), resetAt, true)).not.toBeNull();
});
it("expires even a remounted card when the automatic retry is due, but never extends the reset", () => {
  const cardFor = (nextCheckAt: string) =>
    presentThreadShell(environmentId, {
      ...failure,
      limitRecovery: { runId, resetAt, autoResume: true, nextCheckAt },
    });
  const dueAt = "2026-06-20T00:20:00.000Z";
  const snoozedUntil = "2026-06-20T00:40:00.000Z";
  const snoozed = { ...cardFor(dueAt), snoozedUntil };
  expect(refusedTurnRelease(snoozed, resetAt, true)?.resetMs).toBe(Date.parse(snoozedUntil));
  expect(
    refusedTurnRelease({ ...snoozed, snoozedUntil: "2026-06-22T00:00:00.000Z" }, resetAt, true)
      ?.resetMs,
  ).toBe(Date.parse(resetAt));
  expect(refusedTurnRelease(cardFor(dueAt), resetAt, true)?.resetMs).toBe(Date.parse(dueAt));
  expect(refusedTurnRelease(cardFor("2026-06-22T00:00:00.000Z"), resetAt, true)?.resetMs).toBe(
    Date.parse(resetAt),
  );
});
