import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

// Fork: agents name the advisory threshold `compactionThreshold`; `autoCompactLimit` stays a
// compatible alias and is the stored and wire name, so older peers and events still decode it.
export const compactionThresholdOf = <T>(input: {
  readonly compactionThreshold?: T | undefined;
  readonly autoCompactLimit?: T | undefined;
}): Effect.Effect<T | undefined, OrchestratorMcpFailure> =>
  input.compactionThreshold !== undefined &&
  input.autoCompactLimit !== undefined &&
  input.compactionThreshold !== input.autoCompactLimit
    ? Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message:
            "compactionThreshold and its alias autoCompactLimit disagree. Pass only compactionThreshold.",
        }),
      )
    : Effect.succeed(
        input.compactionThreshold === undefined
          ? input.autoCompactLimit
          : input.compactionThreshold,
      );

/** Rewrites `compactionThreshold` to the alias an older peer also reads before forwarding. */
export const withWireCompactionThreshold = Effect.fnUntraced(function* <P>(params: P) {
  if (typeof params !== "object" || params === null || !("compactionThreshold" in params)) {
    return params;
  }
  const { compactionThreshold: _canonical, ...rest } = params as P & {
    readonly compactionThreshold?: unknown;
    readonly autoCompactLimit?: unknown;
  };
  const value = yield* compactionThresholdOf(params as typeof rest & typeof params);
  return (value === undefined ? rest : { ...rest, autoCompactLimit: value }) as P;
});
