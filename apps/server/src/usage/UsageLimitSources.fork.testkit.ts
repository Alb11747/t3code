import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as UsageLimitSources from "./UsageLimitSources.ts";

type ForkMethods = Omit<
  UsageLimitSources.UsageLimitSources["Service"],
  "current" | "streamChanges" | "refresh" | "consumeResetCredit"
>;

/**
 * The fork's extra UsageLimitSources methods for a test with no quota hub: refreshes finish at
 * once, lookups find nothing, and hub controls die because no hub exists to call.
 */
export const noHubForkMethods: ForkMethods = {
  firstRefreshDone: Effect.void,
  refreshCodexCreditPolicies: Effect.void,
  updateCodexCreditPolicy: () => Effect.die("no quota hub in this test"),
  refreshHttpQuota: () => Effect.die("no quota hub in this test"),
  refreshModelAliases: Effect.void,
  nextPickReset: () => Effect.succeed(null),
  hub: () => Effect.succeed(null),
  control: () => Effect.die("no quota hub in this test"),
  movesOnce: () => Effect.succeed(false),
  routerAlias: () => Effect.succeed((alias: string) => alias),
  removedEndAlias: (_sourceId, _hub, alias) => Effect.succeed(alias),
  nextPick: () => Effect.die("no quota hub in this test"),
  pin: () => Effect.die("no quota hub in this test"),
  unpin: () => Effect.die("no quota hub in this test"),
  margin: () => Effect.die("no quota hub in this test"),
  subscriptionEnd: () => Effect.die("no quota hub in this test"),
  accountSwitches: () => Effect.die("no quota hub in this test"),
};

/** A server with no usage limit sources configured. */
export const layerNoSources = Layer.succeed(
  UsageLimitSources.UsageLimitSources,
  UsageLimitSources.UsageLimitSources.of({
    ...noHubForkMethods,
    current: Effect.succeed([]),
    streamChanges: Stream.make([]),
    refresh: Effect.void,
    consumeResetCredit: () => Effect.die("no usage limit source in this test"),
  }),
);
