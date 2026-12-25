/**
 * Fork: agents read Antigravity quota through t3_usage to choose where work goes, but the
 * provider's own `agy usage` poll runs only every 5 minutes. A read refreshes a staler reading
 * first, waiting briefly, so polling stays slow while an agent's read stays current.
 */
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Stream from "effect/Stream";

import type * as ProviderRegistry from "../provider/ProviderRegistry.ts";

/**
 * A reading older than this is refreshed on read, at most once per window per instance: one
 * `agy usage` read (about 3 s) plus cached health probes. A background poll at this rate would run
 * agy around the clock, including on machines shared with games, so only reads trigger it.
 */
export const ANTIGRAVITY_USAGE_FRESH_MS = 30_000;

/**
 * How long a read waits for that refresh before answering with the cached reading. `agy usage`
 * took about 3 s per read on Lazarus (Dec 2026), so this lets a normal read finish.
 */
export const ANTIGRAVITY_USAGE_WAIT_MS = 5_000;

type Registry = ProviderRegistry.ProviderRegistry["Service"];

const readingTime = (provider: ServerProvider | undefined) =>
  Date.parse(provider?.usageLimits?.checkedAt ?? "");

export function makeAntigravityUsageFreshener(registry: Registry) {
  const attemptedAt = new Map<ProviderInstanceId, number>();
  const inFlight = new Map<ProviderInstanceId, Deferred.Deferred<void>>();

  // Resolves once the instance publishes a reading newer than `before`. The provider's refresh
  // returns before its `agy usage` read lands, so the refresh alone cannot be awaited.
  const newerReading = (instanceId: ProviderInstanceId, before: number) =>
    Stream.concat(Stream.fromEffect(registry.getProviders), registry.streamChanges).pipe(
      Stream.filter((providers) => {
        const after = readingTime(providers.find((entry) => entry.instanceId === instanceId));
        return !Number.isNaN(after) && (Number.isNaN(before) || after > before);
      }),
      Stream.runHead,
    );

  return Effect.fn("ThreadAccounts.freshenAntigravityUsage")(function* () {
    const now = yield* Clock.currentTimeMillis;
    const stale = (yield* registry.getProviders).filter((provider) => {
      if (provider.driver !== "antigravity" || !provider.enabled || !provider.installed) {
        return false;
      }
      const checkedAt = readingTime(provider);
      const attempted = attemptedAt.get(provider.instanceId);
      const age = Math.min(
        Number.isNaN(checkedAt) ? Infinity : now - checkedAt,
        attempted === undefined ? Infinity : now - attempted,
      );
      return age > ANTIGRAVITY_USAGE_FRESH_MS;
    });
    for (const provider of stale) {
      const { instanceId } = provider;
      const done = Deferred.makeUnsafe<void>();
      // Check and claim in one step so concurrent reads share one refresh.
      const claimed = yield* Effect.sync(() => {
        attemptedAt.set(instanceId, now);
        if (inFlight.has(instanceId)) return false;
        inFlight.set(instanceId, done);
        return true;
      });
      if (!claimed) continue;
      // `fresh` skips the provider's own 5-minute `agy usage` throttle, which this bound replaces.
      // The refresh outlives a read that stops waiting; the bound frees the claim if no reading
      // ever lands (a failed read may publish none).
      yield* Effect.all(
        [
          newerReading(instanceId, readingTime(provider)),
          registry.refreshUsageLimits(instanceId, { fresh: true }),
        ],
        { concurrency: "unbounded", discard: true },
      ).pipe(
        Effect.timeoutOption(ANTIGRAVITY_USAGE_FRESH_MS),
        Effect.exit,
        Effect.andThen(Deferred.succeed(done, undefined)),
        Effect.ensuring(Effect.sync(() => inFlight.delete(instanceId))),
        Effect.forkDetach,
      );
    }
    // A read during another read's refresh waits for it too rather than answering stale.
    const waits = [...inFlight.values()];
    if (waits.length === 0) return;
    yield* Effect.forEach(waits, Deferred.await, { concurrency: "unbounded", discard: true }).pipe(
      Effect.timeoutOption(ANTIGRAVITY_USAGE_WAIT_MS),
      Effect.asVoid,
    );
  });
}
