import { describe, expect, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageLimits } from "@t3tools/contracts/providerUsageLimits";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { CodexAdmissionProbe, layer } from "./CodexAdmissionProbe.fork.ts";

const instance = ProviderInstanceId.make("codex");
const sibling = ProviderInstanceId.make("codex_sibling");
const now = Date.parse("2026-12-06T06:00:00Z");
const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
const reading = (
  balance: number,
  email: string | undefined = "one@example.test",
  workspaceId: string | null = "workspace",
  flag = false,
) => ({
  auth: {
    ...(email === undefined ? {} : { email }),
    ...(workspaceId === null ? {} : { workspaceId }),
  },
  usageLimits: {
    checkedAt: iso(now),
    windows: [
      {
        id: "secondary",
        kind: "weekly",
        label: "Weekly",
        usedPercent: 100,
        resetsAt: iso(now + 3_600_000),
      },
    ],
    planType: "plus",
    usageCredits: { hasCredits: true, unlimited: false, balance },
    ...(flag ? { rateLimitReached: true } : {}),
  } satisfies ServerProviderUsageLimits,
});
const testLayer = layer.pipe(Layer.provide(NodeCrypto.layer));

describe("Codex native admission broker", () => {
  it.effect("honors an eligible native workspace even when the instance default is a hub", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const routed: boolean[] = [];
        yield* broker.register(instance, {
          key: "mixed-routes",
          configuration: "default-hub",
          epoch: Effect.succeed("login"),
          read: (_, __, nativeRoute) =>
            Effect.sync(() => {
              routed.push(nativeRoute);
              return nativeRoute
                ? reading(20, "one@example.test", "workspace", true)
                : {
                    checkedAt: iso(now),
                    windows: [],
                    unavailable: { reason: "unsupported" as const },
                  };
            }),
        });
        expect((yield* broker.check(instance, true, true))?.status).toBe("unknown");
        expect((yield* broker.check(instance, true, true, true))?.status).toBe("limited");
        expect(routed).toEqual([false, true]);
        expect(yield* broker.capture(instance, false)).toBeUndefined();
        expect(yield* broker.capture(instance, true)).toMatchObject({ plan: "plus" });
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  // Regression: a read abandoned by re-registration answered from the cell's older evidence.
  it.effect("answers unknown when a re-registration abandons the read", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const started = yield* Deferred.make<void>();
        const gate = yield* Deferred.make<void>();
        let reads = 0;
        const available = {
          ...reading(20),
          usageLimits: { ...reading(20).usageLimits, windows: [] },
        };
        const source = {
          key: "reregistered",
          configuration: "native",
          epoch: Effect.succeed("login"),
          read: () =>
            ++reads === 1
              ? Effect.succeed(available)
              : Deferred.succeed(started, undefined).pipe(
                  Effect.andThen(Deferred.await(gate)),
                  Effect.as(available),
                ),
        };
        yield* broker.register(instance, source);
        expect((yield* broker.check(instance, false, true))?.status).toBe("available");
        const pending = yield* broker.check(instance, false, true).pipe(Effect.forkChild);
        yield* Deferred.await(started);
        yield* broker.register(instance, { ...source, configuration: "changed" });
        yield* Deferred.succeed(gate, undefined);
        expect((yield* Fiber.join(pending))?.status).toBe("unknown");
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  // Regression: a held native run woke on a credential change and was admitted without a probe.
  it.effect("probes a credential with no evidence even when a wake asks not to refresh", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        let epoch = "login";
        let reads = 0;
        yield* broker.register(instance, {
          key: "epoch-change",
          configuration: "native",
          epoch: Effect.sync(() => epoch),
          read: () =>
            Effect.sync(() => {
              reads++;
              return reading(20, "one@example.test", "workspace", true);
            }),
        });
        expect((yield* broker.check(instance, true, false, true))?.status).toBe("limited");
        expect(reads).toBe(1);
        expect((yield* broker.check(instance, true, false, true))?.status).toBe("limited");
        expect(reads).toBe(1);
        // A token refresh rewrites auth.json: the new epoch is probed before it decides.
        epoch = "refreshed";
        expect((yield* broker.check(instance, true, false, true))?.status).toBe("limited");
        expect(reads).toBe(2);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  // Regression: a held run woke at its deadline and was released on the reading from before
  // the hold, so a plan-only run could spend paid credits unverified.
  it.effect("reads the account again before releasing on stale evidence", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        let reads = 0;
        yield* broker.register(instance, {
          key: "stale-release",
          configuration: "native",
          epoch: Effect.succeed("login"),
          read: () =>
            Effect.sync(() => {
              reads++;
              return {
                ...reading(20, "one@example.test", "workspace", true),
                usageLimits: {
                  checkedAt: iso(now),
                  windows: [],
                  planType: "plus",
                  rateLimitReached: true as const,
                },
              };
            }),
        });
        expect((yield* broker.check(instance, true, true, true))?.status).toBe("limited");
        expect(reads).toBe(1);
        // Mid-hold wakes reuse the evidence that still limits.
        yield* TestClock.adjust("14 minutes");
        expect((yield* broker.check(instance, true, false, true))?.status).toBe("limited");
        expect(reads).toBe(1);
        // Past the flag's recheck the old reading would admit, so it reads first.
        yield* TestClock.adjust("2 minutes");
        expect((yield* broker.check(instance, true, false, true))?.status).toBe("limited");
        expect(reads).toBe(2);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  // Regression (review r4): admission came from old evidence when a limit expired within the
  // 2-minute window the earlier rule trusted.
  describe("plan-only admission always reads the account", () => {
    const register = (
      broker: (typeof CodexAdmissionProbe)["Service"],
      key: string,
      next: () => ReturnType<typeof reading>,
      latencyMs = 0,
    ) => {
      const reads = { count: 0 };
      return broker
        .register(instance, {
          key,
          configuration: "native",
          epoch: Effect.succeed("login"),
          read: () =>
            Effect.sleep(latencyMs).pipe(
              Effect.andThen(
                Effect.sync(() => {
                  reads.count++;
                  return next();
                }),
              ),
            ),
        })
        .pipe(Effect.as(reads));
    };

    it.effect("reads again when a limit resets within two minutes of its reading", () =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(now);
          const broker = yield* CodexAdmissionProbe;
          const soon = () => {
            const flagged = reading(20, "one@example.test", "workspace", true);
            return {
              ...flagged,
              usageLimits: {
                ...flagged.usageLimits,
                windows: [{ ...flagged.usageLimits.windows[0]!, resetsAt: iso(now + 90_000) }],
              },
            };
          };
          let next = soon;
          yield* register(broker, "reset-soon", () => next());
          expect((yield* broker.check(instance, true, true, true))?.status).toBe("limited");
          // Let the follow-up probe land, then the reset slips: still flagged, now for an hour.
          // The last reading is under two minutes old and would admit.
          yield* TestClock.adjust("90 seconds");
          next = () => reading(20, "one@example.test", "workspace", true);
          expect((yield* broker.check(instance, true, false, true))?.status).toBe("limited");
        }),
      ).pipe(Effect.provide(testLayer)),
    );

    it.effect("reads before admitting a credit-allowed hold at its deadline", () =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(now);
          const broker = yield* CodexAdmissionProbe;
          const reads = yield* register(broker, "credit-hold", () =>
            reading(20, "one@example.test", "workspace", true),
          );
          expect((yield* broker.check(instance, false, true, true))?.status).toBe("limited");
          // A wake mid-hold reuses the evidence that still limits.
          yield* TestClock.adjust("30 minutes");
          expect((yield* broker.check(instance, false, false, true))?.status).toBe("limited");
          expect(reads.count).toBe(1);
          // At the window's reset the old reading would admit; the reset slipped, so read.
          yield* TestClock.adjust("30 minutes");
          expect((yield* broker.check(instance, false, false, true))?.status).toBe("limited");
          expect(reads.count).toBe(2);
        }),
      ).pipe(Effect.provide(testLayer)),
    );

    it.effect("arms the drain follow-up when it admits on a full window", () =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(now);
          const broker = yield* CodexAdmissionProbe;
          const reads = yield* register(broker, "full-window", () => reading(20));
          expect((yield* broker.check(instance, true, true, true))?.status).toBe("available");
          yield* TestClock.adjust("3 minutes");
          // Without refresh, an admitting check still reads, which starts the drain watch.
          expect((yield* broker.check(instance, true, false, true))?.status).toBe("available");
          const admitted = reads.count;
          yield* TestClock.adjust("61 seconds");
          expect(reads.count).toBeGreaterThan(admitted);
        }),
      ).pipe(Effect.provide(testLayer)),
    );
  });

  it.effect("shares a credential flight across instances and owns it when a waiter cancels", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const requested = yield* Deferred.make<void>();
        const completion = yield* Deferred.make<ReturnType<typeof reading>>();
        let reads = 0;
        const source = {
          key: "native-home",
          configuration: "config",
          epoch: Effect.succeed("login"),
          read: () =>
            Effect.gen(function* () {
              reads += 1;
              yield* Deferred.succeed(requested, undefined);
              return yield* Deferred.await(completion);
            }),
        };
        yield* broker.register(instance, source);
        yield* broker.register(sibling, {
          ...source,
          configuration: "different-launch-args",
          read: () =>
            Effect.sync(() => {
              reads += 1;
              return reading(19);
            }),
        });
        const first = yield* broker.read(instance).pipe(Effect.forkChild);
        yield* Deferred.await(requested);
        const other = yield* broker
          .read(sibling)
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Fiber.interrupt(first);
        yield* Deferred.succeed(completion, reading(20));
        expect(yield* Fiber.join(other)).toEqual(reading(20));
        expect(reads).toBe(1);
        yield* TestClock.adjust("1 second");
        expect((yield* broker.check(sibling, true, true))?.status).toBe("limited");
        expect((yield* broker.check(instance, true, false))?.status).toBe("limited");
        expect((yield* broker.capture(instance))?.generation).toBe(
          (yield* broker.capture(sibling))?.generation,
        );
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.effect("invalidates hold generation on same-workspace login switch during a failed read", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        let failed = false;
        yield* broker.register(instance, {
          key: "native-home",
          configuration: "config",
          epoch: Effect.succeed("login"),
          read: () =>
            Effect.sync(() =>
              failed
                ? {
                    auth: { email: "two@example.test" },
                    usageLimits: {
                      checkedAt: iso(now),
                      windows: [],
                      unavailable: { reason: "probeFailed" as const },
                    },
                  }
                : reading(20, "one@example.test", "workspace", true),
            ),
        });
        const old = yield* broker.check(instance, true, true);
        expect(old?.status).toBe("limited");
        failed = true;
        const current = yield* broker.check(instance, true, true);
        expect(current?.status).toBe("unknown");
        expect(current?.generation).not.toBe(old?.generation);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.effect("discards an old login's in-flight result before ingest", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const requested = yield* Deferred.make<void>();
        const completion = yield* Deferred.make<void>();
        let epoch = "first";
        yield* broker.register(instance, {
          key: "native-home",
          configuration: "config",
          epoch: Effect.sync(() => epoch),
          read: () =>
            Effect.gen(function* () {
              if (epoch !== "first") return reading(19, "two@example.test", "workspace");
              yield* Deferred.succeed(requested, undefined);
              yield* Deferred.await(completion);
              return reading(20, "one@example.test", "workspace", true);
            }),
        });
        const first = yield* broker.read(instance).pipe(Effect.forkChild);
        yield* Deferred.await(requested);
        epoch = "second";
        const other = yield* broker
          .check(instance, true, true)
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.succeed(completion, undefined);
        expect(yield* Fiber.join(first)).toBeUndefined();
        expect((yield* Fiber.join(other))?.status).toBe("available");
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.effect("runs a follow-up for a bare full plan window and wakes on a drain", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const second = yield* Deferred.make<number>();
        let count = 0;
        yield* broker.register(instance, {
          key: "native-home",
          configuration: "config",
          epoch: Effect.succeed("login"),
          read: () =>
            Effect.gen(function* () {
              count += 1;
              if (count === 2) yield* Deferred.succeed(second, yield* Clock.currentTimeMillis);
              return reading(count === 1 ? 20 : 19);
            }),
        });
        expect((yield* broker.check(instance, true, true))?.status).toBe("available");
        const wake = yield* broker.changes.pipe(
          Stream.runHead,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* TestClock.adjust("60 seconds");
        expect(yield* Deferred.await(second)).toBe(now + 60_000);
        yield* Fiber.join(wake);
        expect((yield* broker.check(instance, true, false))?.status).toBe("limited");
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.effect("shares a latch across homes, epoch and plan changes until a verified refill", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        let epoch = "first";
        let siblingEpoch = "sibling";
        let first = reading(20);
        let other = reading(19);
        yield* broker.register(instance, {
          key: "home-one",
          configuration: "native",
          epoch: Effect.sync(() => epoch),
          read: () => Effect.sync(() => first),
        });
        yield* broker.register(sibling, {
          key: "home-two",
          configuration: "native",
          epoch: Effect.sync(() => siblingEpoch),
          read: () => Effect.sync(() => other),
        });
        const check = (id = instance) => broker.check(id, true, true, true);
        expect((yield* check())?.status).toBe("available");
        yield* TestClock.adjust(1);
        expect((yield* check(sibling))?.status).toBe("limited");
        epoch = "rewritten";
        first = reading(19, "one@example.test", null);
        expect((yield* check())?.status).toBe("unknown");
        first = reading(19, "two@example.test");
        expect((yield* check())?.status).toBe("available");
        const original = reading(19);
        first = { ...original, usageLimits: { ...original.usageLimits, planType: "free" } };
        expect((yield* check())?.status).toBe("available");
        first = original;
        expect((yield* check())?.status).toBe("limited");
        yield* TestClock.adjust(1);
        const refill = {
          ...original,
          usageLimits: {
            ...original.usageLimits,
            windows: original.usageLimits.windows.map((w) => ({ ...w, usedPercent: 0 })),
          },
        };
        const inheritedPlan = { ...refill, drainPlan: null };
        yield* broker.register(sibling, {
          key: "home-two",
          configuration: "native",
          epoch: Effect.sync(() => siblingEpoch),
          read: () => Effect.succeed(inheritedPlan),
        });
        expect((yield* check(sibling))?.status).toBe("limited");
        siblingEpoch = "unbound";
        expect(yield* broker.capture(sibling, true)).toMatchObject({ plan: undefined });
        first = refill;
        const wake = yield* broker.changes.pipe(
          Stream.runHead,
          Effect.forkChild({ startImmediately: true }),
        );
        expect((yield* check())?.status).toBe("available");
        expect(Option.getOrUndefined(yield* Fiber.join(wake))).toEqual([instance, sibling]);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.effect(
    "samples a newly full weekly window alongside a session latch, then rechecks without a lease",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(now);
          const broker = yield* CodexAdmissionProbe;
          const reads: number[] = [];
          const usage = (balance: number, weekly: number, session = 100) => {
            const base = reading(balance);
            const row = base.usageLimits.windows[0]!;
            return {
              ...base,
              usageLimits: {
                ...base.usageLimits,
                windows: [
                  {
                    ...row,
                    id: "primary",
                    kind: "session" as const,
                    usedPercent: session,
                    resetsAt: iso(now + 20 * 60_000),
                  },
                  { ...row, usedPercent: weekly, resetsAt: iso(now + 7 * 24 * 3_600_000) },
                ],
              },
            };
          };
          const baseline = usage(20, 90);
          let current: ReturnType<typeof usage> | undefined = {
            ...baseline,
            usageLimits: {
              ...baseline.usageLimits,
              windows: baseline.usageLimits.windows.slice(0, 1),
            },
          };
          yield* broker.register(instance, {
            key: "home",
            configuration: "native",
            epoch: Effect.succeed("login"),
            read: () =>
              Clock.currentTimeMillis.pipe(
                Effect.map((at) => {
                  reads.push(at);
                  return current;
                }),
              ),
          });
          const check = (refresh: boolean) => broker.check(instance, true, refresh, true);
          expect((yield* check(true))?.status).toBe("available");
          current = usage(19, 100);
          yield* TestClock.adjust("1 minute");
          expect((yield* check(false))?.status).toBe("limited");
          current = usage(18, 100);
          yield* TestClock.adjust("1 minute");
          expect(reads).toEqual([now, now + 60_000, now + 120_000]);
          expect(yield* check(false)).toMatchObject({ until: now + 7 * 24 * 3_600_000 });
          current = undefined;
          yield* TestClock.adjust("14 minutes");
          expect(reads.at(-1)).toBe(now + 16 * 60_000);
          yield* TestClock.adjust("14 minutes");
          expect(reads).toHaveLength(4);
          current = usage(18, 0, 0);
          const wake = yield* broker.changes.pipe(
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* TestClock.adjust("1 minute");
          expect(Option.getOrUndefined(yield* Fiber.join(wake))).toEqual([instance]);
          expect(reads.at(-1)).toBe(now + 31 * 60_000);
          expect((yield* check(false))?.status).toBe("available");
        }),
      ).pipe(Effect.provide(testLayer)),
  );

  it.effect("keeps the latch recheck when a short sampling watch ends", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const reads: number[] = [];
        const usage = (balance: number, sessionReset: number, weekly = 100) => {
          const base = reading(balance);
          const week = { ...base.usageLimits.windows[0]!, usedPercent: weekly };
          const session = {
            ...week,
            kind: "session" as const,
            id: "primary",
            usedPercent: 100,
            resetsAt: iso(sessionReset),
          };
          return { ...base, usageLimits: { ...base.usageLimits, windows: [week, session] } };
        };
        let current = usage(20, now + 1_200_000);
        yield* broker.register(instance, {
          key: "home",
          configuration: "native",
          epoch: Effect.succeed("login"),
          read: () =>
            Clock.currentTimeMillis.pipe(
              Effect.map((at) => {
                reads.push(at);
                return current;
              }),
            ),
        });
        yield* broker.read(instance, true);
        yield* TestClock.adjust(1);
        current = usage(19, now + 1_500_000);
        yield* broker.read(instance, true);
        expect(yield* broker.check(instance, true, false, true)).toMatchObject({
          status: "limited",
        });
        const receipt = (yield* broker.capture(instance, true))!;
        yield* broker.setRunning(instance, receipt, "turn", true);
        yield* TestClock.adjust(1);
        yield* broker.read(instance, true);
        yield* broker.setRunning(instance, receipt, "turn", false);
        yield* TestClock.adjust(60_000);
        expect(reads).toEqual([now, now + 1, now + 2]);
        current = usage(19, now + 1_500_000, 0);
        const wake = yield* broker.changes.pipe(
          Stream.runHead,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* TestClock.adjust(839_999);
        expect(reads).toEqual([now, now + 1, now + 2, now + 900_001]);
        expect(Option.getOrUndefined(yield* Fiber.join(wake))).toEqual([instance]);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.effect("re-arms headless latch reads across repeated mid-read auth rewrites", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const reads: number[] = [];
        let epoch = 0;
        yield* broker.register(instance, {
          key: "home",
          configuration: "native",
          epoch: Effect.sync(() => String(epoch)),
          read: () =>
            Clock.currentTimeMillis.pipe(
              Effect.map((at) => {
                reads.push(at);
                if (reads.length === 3 || reads.length === 4) epoch++;
                const base = reading(reads.length === 1 ? 20 : 19);
                return reads.length !== 5
                  ? base
                  : {
                      ...base,
                      usageLimits: {
                        ...base.usageLimits,
                        windows: base.usageLimits.windows.map((window) => ({
                          ...window,
                          usedPercent: 0,
                        })),
                      },
                    };
              }),
            ),
        });
        yield* broker.read(instance, true);
        yield* TestClock.adjust(1);
        yield* broker.read(instance, true);
        yield* TestClock.adjust("30 minutes");
        expect(reads).toEqual([now, now + 1, now + 900_001, now + 1_800_001]);
        const wake = yield* broker.changes.pipe(
          Stream.runHead,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* TestClock.adjust("15 minutes");
        expect(reads).toHaveLength(5);
        expect(reads.at(-1)).toBe(now + 2_700_001);
        expect(Option.getOrUndefined(yield* Fiber.join(wake))).toEqual([instance]);
        yield* TestClock.adjust("15 minutes");
        expect(reads).toHaveLength(5);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.effect("lets the normal due check read when a latch expires at the next interval", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const reset = now + 900_001;
        let reads = 0;
        yield* broker.register(instance, {
          key: "home",
          configuration: "native",
          epoch: Effect.succeed("login"),
          read: () =>
            Effect.sync(() => {
              const base = reading(++reads === 1 ? 20 : 19);
              return {
                ...base,
                usageLimits: {
                  ...base.usageLimits,
                  windows: base.usageLimits.windows.map((window) => ({
                    ...window,
                    resetsAt: iso(reset),
                  })),
                },
              };
            }),
        });
        yield* broker.read(instance, true);
        yield* TestClock.adjust(1);
        yield* broker.read(instance, true);
        yield* TestClock.adjust("15 minutes");
        expect(reads).toBe(2);
        expect(yield* broker.check(instance, true, false, true)).toMatchObject({
          status: "available",
        });
        expect(reads).toBe(3);
      }),
    ).pipe(Effect.provide(testLayer)),
  );

  it.effect(
    "treats a replacement's unverified first read as potentially matching another account",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          yield* TestClock.setTime(now);
          const broker = yield* CodexAdmissionProbe;
          let rewritten = false;
          let siblingReading = reading(20, "two@example.test");
          yield* broker.register(instance, {
            key: "home-one",
            configuration: "native",
            epoch: Effect.sync(() => (rewritten ? "second" : "first")),
            read: () =>
              Effect.sync(() => (rewritten ? reading(19, "two@example.test", null) : reading(20))),
          });
          yield* broker.register(sibling, {
            key: "home-two",
            configuration: "native",
            epoch: Effect.succeed("login"),
            read: () => Effect.sync(() => siblingReading),
          });
          expect(yield* broker.check(instance, true, true)).toMatchObject({ status: "available" });
          yield* broker.read(sibling, true);
          yield* TestClock.adjust(1);
          siblingReading = reading(19, "two@example.test");
          expect(yield* broker.check(sibling, true, true)).toMatchObject({ status: "limited" });
          rewritten = true;
          expect(yield* broker.check(instance, true, true)).toMatchObject({ status: "unknown" });
        }),
      ).pipe(Effect.provide(testLayer)),
  );

  it.effect("does not borrow a balance or plan across an unidentified workspace read", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(now);
        const broker = yield* CodexAdmissionProbe;
        const data = [reading(20), reading(19, "one@example.test", null), reading(18)];
        const previousIdentity: Array<string | undefined> = [];
        yield* broker.register(instance, {
          key: "native-home",
          configuration: "config",
          epoch: Effect.succeed("login"),
          read: (_plan, identity) =>
            Effect.sync(() => {
              previousIdentity.push(identity);
              return data.shift();
            }),
        });
        for (let i = 0; i < 3; i += 1) {
          expect((yield* broker.check(instance, true, true))?.status).toBe("available");
          yield* TestClock.adjust(1);
        }
        expect(previousIdentity[0]).toBeUndefined();
        expect(previousIdentity[1]).toBeDefined();
      }),
    ).pipe(Effect.provide(testLayer)),
  );
});
