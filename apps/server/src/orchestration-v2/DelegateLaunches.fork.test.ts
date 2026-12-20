import { assert, it } from "@effect/vitest";
import { ProviderInstanceId, RunAttemptId, ThreadId, TurnItemId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { freshDelegateWindows } from "../usage/DelegateQuota.fork.ts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Deferred from "effect/Deferred";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";

it.effect.each([
  "verified",
  "unverified",
  "changed",
  "new failure",
  "later evidence",
  "preview refresh",
  "native",
] as const)("keeps pooled quota recovery scoped to the waiting attempt: %s", (scenario) =>
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const instance = ProviderInstanceId.make("codex");
    const now = yield* DateTime.now;
    const fail = (at: DateTime.Utc) =>
      launches.observe(
        instance,
        {
          id: TurnItemId.make("limit"),
          status: "failed",
          startedAt: now,
          updatedAt: at,
          providerThreadId: null,
          failure: {
            class: "usage_limit",
            code: "usageLimitExceeded",
            message: "usage limit",
            retryable: false,
            resetAt: DateTime.formatIso(DateTime.add(now, { days: 1 })),
          },
        },
        {
          timedRetries: new Map(),
          ...(scenario === "native" ? {} : { delegateHubIdentity: "pool" }),
          model: "gpt-6.1-terra",
        },
      );
    yield* fail(now);
    yield* TestClock.adjust("1 minute");
    const foreground = RunAttemptId.make("foreground");
    yield* launches.accepted(foreground);
    yield* launches.finish(foreground, true);
    let available =
      scenario !== "preview refresh" && scenario !== "later evidence" && scenario !== "unverified";
    const checked = yield* Deferred.make<void>();
    let checks = 0;
    const started: string[] = [];
    const launch = (id: string) =>
      Effect.gen(function* () {
        const grant = yield* launches.acquire(
          instance,
          ThreadId.make("parent"),
          RunAttemptId.make(id),
          { capacity: 2, release: Effect.void },
          "gpt-6.3-astra",
          undefined,
          (identity, after) =>
            Effect.gen(function* () {
              if (id !== "child") return;
              assert.strictEqual(identity, "pool");
              assert.strictEqual(after, DateTime.toEpochMillis(now));
              yield* Deferred.succeed(checked, undefined);
              if (!available) return;
              checks++;
              if (checks === 2 && scenario === "new failure") yield* fail(yield* DateTime.now);
              return checks === 2 && scenario === "changed" ? "other" : "route";
            }),
        );
        if (yield* grant.valid) started.push(id);
      }).pipe(Effect.scoped, Effect.forkScoped);
    if (scenario !== "unverified") yield* launch("sibling");
    const child = yield* launch("child");
    if (scenario === "native") yield* TestClock.adjust("15 minutes");
    else yield* Deferred.await(checked);
    if (scenario === "later evidence" || scenario === "preview refresh") {
      assert.deepEqual(started, []);
      available = true;
      if (scenario === "preview refresh") yield* TestClock.adjust("15 minutes");
      else yield* launches.finish(foreground, true, "pool");
    }
    if (available && scenario !== "native") yield* Fiber.join(child);
    else yield* TestClock.adjust("15 minutes");
    assert.deepEqual(
      started,
      scenario === "verified" || scenario === "later evidence" || scenario === "preview refresh"
        ? ["child"]
        : [],
    );
    if (scenario === "new failure" || scenario === "changed") assert.strictEqual(checks, 2);
    if (scenario === "unverified") {
      // Missing short-window proof prevents early release only.
      yield* TestClock.adjust("24 hours");
      yield* Fiber.join(child);
      assert.deepEqual(started, ["child"]);
    }
  }).pipe(
    Effect.provide(DelegateLaunches.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty))),
  ),
);

it("requires both window observations after the refusal and within the two-minute freshness bound", () => {
  const now = Date.parse("2026-12-20T00:10:00Z");
  const recent = "2026-12-20T00:08:00Z";
  const pair = { "5h": recent, "7d": recent };
  const ok = (windows: unknown) => freshDelegateWindows(windows, now - 180_000, now);
  assert.isTrue(ok(pair));
  assert.isFalse(freshDelegateWindows(pair, now - 120_000, now));
  for (const key of ["5h", "7d"]) {
    for (const value of [
      undefined,
      null,
      "invalid",
      "2026-12-20T00:07:59Z",
      "2026-12-20T00:10:01Z",
    ]) {
      assert.isFalse(ok({ ...pair, [key]: value }));
    }
  }
  assert.isFalse(ok({ primary: { window_minutes: 10080, used_percent: 5, plan: "pro" } }));
});
