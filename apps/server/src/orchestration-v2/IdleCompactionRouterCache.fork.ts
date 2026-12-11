import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderThread,
  OrchestrationV2ThreadProjection,
  RouterSessionCache,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import { lastStartedOrPendingRun } from "./IdleCompaction.ts";
import { ProviderAdapterRegistryV2 } from "./ProviderAdapterRegistry.ts";
import { RuntimePolicyV2 } from "./RuntimePolicy.ts";

const unsupported: RouterSessionCache = { kind: "unsupported" };

/**
 * Fork: reads the quota router's current warm entry for a thread's Claude conversation (router
 * 0.72 `control/cache?session=`). After a stopped stall the router refreshed the cache with
 * requests the turn's usage never saw (rule 3.1), so only the router knows the real deadline.
 * Without the layer, or on a router without the lookup, every read is `unsupported`.
 */
export class RouterSessionCacheReader extends Context.Reference<{
  readonly read: (input: {
    readonly thread: OrchestrationV2AppThread;
    readonly providerThread: OrchestrationV2ProviderThread;
  }) => Effect.Effect<RouterSessionCache>;
}>("t3/orchestration-v2/RouterSessionCacheReader", {
  defaultValue: () => ({ read: () => Effect.succeed(unsupported) }),
}) {}

export const layer = Layer.effect(
  RouterSessionCacheReader,
  Effect.gen(function* () {
    const adapters = yield* ProviderAdapterRegistryV2;
    const runtimePolicy = yield* RuntimePolicyV2;
    return {
      read: Effect.fn("RouterSessionCacheReader.read")(
        function* ({ thread, providerThread }) {
          const session = providerThread.nativeThreadRef?.nativeId;
          if (session == null) return unsupported;
          const adapter = yield* adapters.get(providerThread.providerInstanceId);
          if (adapter.readRouterSessionCache === undefined) return unsupported;
          const policy = yield* runtimePolicy.resolve({
            thread,
            modelSelection: thread.modelSelection,
          });
          return yield* adapter.readRouterSessionCache({ cwd: policy.cwd, session });
        },
        Effect.catchCause((cause) =>
          Effect.logDebug("router session cache read failed", { cause }).pipe(
            Effect.as(unsupported),
          ),
        ),
      ),
    };
  }),
);

/**
 * What replaces the usage reading's cache expiry for a warm-only compaction: the router's current
 * entry when it has one, even when it is earlier than the usage reading; null when the router says
 * nothing is warm; undefined (keep the usage reading) on a router without the lookup. A later
 * usage reading never beats the router's entry, since a refresh can fail after it.
 */
export function routerCacheOverride(router: RouterSessionCache): string | null | undefined {
  switch (router.kind) {
    case "entry":
      return router.expiresAt;
    case "cold":
      return null;
    case "unsupported":
      return undefined;
  }
}

export const withCacheOverride = (
  usageExpiresAt: string | undefined,
  override: string | null | undefined,
) => (override === undefined ? usageExpiresAt : (override ?? undefined));

type Reader = (typeof RouterSessionCacheReader)["Service"];

/** The router's entry for a conversation, as an override of the usage reading. */
export const readCacheOverride = (
  reader: Reader,
  thread: OrchestrationV2AppThread,
  providerThread: OrchestrationV2ProviderThread | undefined,
) =>
  providerThread === undefined
    ? Effect.undefined
    : reader.read({ thread, providerThread }).pipe(Effect.map(routerCacheOverride));

/**
 * Reads the router only after a stopped turn, where the usage reading can be stale: a running
 * stall's refreshes reach only the router. A finished turn's own usage is current.
 */
export const stoppedTurnCacheOverride = (
  reader: Reader,
  input: {
    readonly latestRunStatus: string | undefined;
    readonly thread: OrchestrationV2AppThread;
    readonly providerThread: OrchestrationV2ProviderThread | undefined;
  },
) =>
  input.latestRunStatus === "interrupted"
    ? readCacheOverride(reader, input.thread, input.providerThread)
    : Effect.undefined;

/**
 * The dispatch-time recheck's read, through the adapter and policy it already resolved, so the
 * scheduler and the recheck apply the same router entry.
 */
export const stoppedTurnRouterOverride = (
  projection: Pick<OrchestrationV2ThreadProjection, "thread" | "runs" | "providerThreads">,
  adapter: Pick<ProviderAdapter.ProviderAdapterV2["Service"], "readRouterSessionCache">,
  cwd: string | null,
) => {
  const session = projection.providerThreads.find(
    (candidate) => candidate.id === projection.thread.activeProviderThreadId,
  )?.nativeThreadRef?.nativeId;
  return lastStartedOrPendingRun(projection.runs)?.status !== "interrupted" ||
    session == null ||
    adapter.readRouterSessionCache === undefined
    ? Effect.undefined
    : adapter.readRouterSessionCache({ cwd, session }).pipe(Effect.map(routerCacheOverride));
};

/**
 * The cache expiry a warm-only compaction turn starts with. An account move's own compaction
 * always asks the router, since a live stall's refreshes reach only it; an idle compaction asks
 * after a stopped turn. A cold answer gives `now`, so the adapter refuses the compaction.
 */
export const warmOnlyCompactionExpiry = Effect.fn("RouterSessionCache.warmOnlyCompactionExpiry")(
  function* (
    reader: Reader,
    input: {
      readonly usageExpiresAt: string | undefined;
      readonly accountMove: boolean;
      readonly previousRunStatus: string | undefined;
      readonly thread: OrchestrationV2AppThread;
      readonly providerThread: OrchestrationV2ProviderThread | undefined;
      readonly now: DateTime.Utc;
    },
  ) {
    const override = input.accountMove
      ? yield* readCacheOverride(reader, input.thread, input.providerThread)
      : yield* stoppedTurnCacheOverride(reader, {
          latestRunStatus: input.previousRunStatus,
          thread: input.thread,
          providerThread: input.providerThread,
        });
    if (override === null) return input.now;
    const expiresAt = withCacheOverride(input.usageExpiresAt, override);
    return expiresAt === undefined ? undefined : Option.getOrUndefined(DateTime.make(expiresAt));
  },
);
