import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";

export const syncDiagnostics = process.env.T3_SYNC_DIAGNOSTICS === "1";

export function peerState(phase: string) {
  process.stderr.write(
    JSON.stringify({ phase, resources: process.getActiveResourcesInfo() }) + "\n",
  );
}

/**
 * Fork: the environment descriptor route also reports whether provider starts are degraded,
 * which a served peer answers from this one field of the provider session manager.
 */
export const layerProviderStartsHealthy = Layer.mock(
  ProviderSessionManager.ProviderSessionManagerV2,
)({
  providerStartDegraded: Effect.succeed(false),
});
