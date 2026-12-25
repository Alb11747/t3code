import type { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type { ThreadUsageCheck } from "../usage/ThreadUsageCheck.fork.ts";
export const encodePolicyKey = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

type Policy = NonNullable<(typeof ThreadUsageCheck)["Service"]["routerPolicy"]>;
type Watch = { generation: string | null; revision: number; active: boolean };

export const makePolicyWake = Effect.fnUntraced(function* (
  policy: { sources: Pick<Policy["sources"], "hub" | "policyGeneration"> },
  invalidate: Effect.Effect<void>,
) {
  const scope = yield* Effect.scope;
  const { sources } = policy;
  const watches = new Map<UsageLimitSourceId, Watch>();
  let serial = 0;
  const seen = new Map<string, number>();
  const observe = Effect.fnUntraced(function* (id: UsageLimitSourceId, watch: Watch) {
    while (watch.active && sources.policyGeneration) {
      const hub = yield* sources.hub(id);
      const since = watch.generation;
      const generation = hub ? yield* sources.policyGeneration(hub, since ?? undefined) : null;
      if (!watch.active) return;
      if (generation !== since) {
        watch.generation = generation;
        watch.revision = ++serial;
        yield* invalidate;
      }
      // Older hubs and disconnected endpoints must not spin or replace durable deadlines.
      if (!generation) yield* Effect.sleep("30 seconds");
      else if (generation === since) yield* Effect.sleep("1 second");
    }
  });
  const active = new Set<string>();
  const hubs = new Set<UsageLimitSourceId>();
  const register = Effect.fnUntraced(function* (id: UsageLimitSourceId, key: string) {
    active.add(key);
    hubs.add(id);
    let watch = watches.get(id);
    if (!watch) {
      watch = { generation: null, revision: 0, active: true };
      watches.set(id, watch);
      yield* observe(id, watch).pipe(Effect.forkIn(scope));
    }
    if (!watch.generation || seen.get(key) === watch.revision) return;
    return { generation: watch.generation, revision: watch.revision };
  });
  return {
    register,
    seen,
    finish() {
      for (const [id, watch] of watches)
        if (!hubs.has(id)) {
          watch.active = false;
          watches.delete(id);
        }
      for (const key of seen.keys()) if (!active.has(key)) seen.delete(key);
      active.clear();
      hubs.clear();
    },
  };
});
