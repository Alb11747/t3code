import { describe, expect, it } from "@effect/vitest";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import type * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import {
  ANTIGRAVITY_USAGE_FRESH_MS,
  ANTIGRAVITY_USAGE_WAIT_MS,
  makeAntigravityUsageFreshener,
} from "./antigravityUsageFreshness.fork.ts";

const instanceId = ProviderInstanceId.make("antigravity");

const providerReadAt = (ms: number) =>
  ({
    instanceId,
    driver: ProviderDriverKind.make("antigravity"),
    enabled: true,
    installed: true,
    usageLimits: { checkedAt: DateTime.formatIso(DateTime.makeUnsafe(ms)), windows: [] },
  }) as unknown as ServerProvider;

// Like the real provider, the fake refresh returns before its reading lands; `land` publishes it.
const setup = Effect.fn(function* (readingAgeMs: number) {
  const now = yield* Clock.currentTimeMillis;
  let current = [providerReadAt(now - readingAgeMs)];
  const changes = yield* PubSub.unbounded<ReadonlyArray<ServerProvider>>();
  let refreshes = 0;
  const registry = {
    getProviders: Effect.sync(() => current),
    streamChanges: Stream.fromPubSub(changes),
    refreshUsageLimits: () =>
      Effect.sync(() => {
        refreshes += 1;
      }),
  } as unknown as ProviderRegistry.ProviderRegistry["Service"];
  const land = Effect.fn(function* () {
    current = [providerReadAt(yield* Clock.currentTimeMillis)];
    yield* PubSub.publish(changes, current);
  });
  return {
    freshen: makeAntigravityUsageFreshener(registry),
    land,
    refreshes: () => refreshes,
  };
});

describe("makeAntigravityUsageFreshener", () => {
  it.effect("answers at once from a reading younger than the bound", () =>
    Effect.gen(function* () {
      const { freshen, refreshes } = yield* setup(ANTIGRAVITY_USAGE_FRESH_MS / 2);
      yield* freshen();
      expect(refreshes()).toBe(0);
    }),
  );

  it.effect("waits for the new reading, shared by concurrent reads", () =>
    Effect.gen(function* () {
      const { freshen, land, refreshes } = yield* setup(5 * 60_000);
      const first = yield* Effect.forkChild(freshen());
      const second = yield* Effect.forkChild(freshen());
      yield* TestClock.adjust(1_000);
      expect(first.pollUnsafe()).toBeUndefined();
      yield* land();
      yield* Fiber.join(first);
      yield* Fiber.join(second);
      expect(refreshes()).toBe(1);
    }),
  );

  it.effect("answers from the cache when no reading lands in time, without stacking", () =>
    Effect.gen(function* () {
      const { freshen, refreshes } = yield* setup(5 * 60_000);
      const read = yield* Effect.forkChild(freshen());
      yield* TestClock.adjust(ANTIGRAVITY_USAGE_WAIT_MS);
      yield* Fiber.join(read);
      const again = yield* Effect.forkChild(freshen());
      yield* TestClock.adjust(ANTIGRAVITY_USAGE_WAIT_MS);
      yield* Fiber.join(again);
      expect(refreshes()).toBe(1);
    }),
  );
});
