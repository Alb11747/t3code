/**
 * Fork: routine spans are sampled at Debug too (only Trace keeps them all), and bulk client RPCs
 * such as getTurnItem count as routine, so a Debug install's trace file does not rotate away
 * incident evidence within minutes. Measurements and reasons: fork/CHANGES.md.
 */
import { ORCHESTRATION_V2_WS_METHODS } from "@t3tools/contracts/orchestrationV2";
import { routineSpan } from "@t3tools/shared/routineSpan";
import * as Effect from "effect/Effect";
import * as LogLevel from "effect/LogLevel";

/** WebSocket RPC methods whose spans (and their descendants) count as routine. */
const ROUTINE_RPC_METHODS: ReadonlySet<string> = new Set([ORCHESTRATION_V2_WS_METHODS.getTurnItem]);

/**
 * Marks a bulk method's RPC span and every span under it routine, forked fibers included; wrap
 * shared work started there (a cache fill others reuse) in `withoutRoutineSpans` if it matters.
 */
export const withRoutineRpcSpans =
  (method: string) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    ROUTINE_RPC_METHODS.has(method) ? Effect.annotateSpans(effect, routineSpan) : effect;

/** Whether the local trace file samples routine spans; see the module comment for the levels. */
export const sampleRoutineSpans = (config: {
  readonly traceTimingEnabled: boolean;
  readonly traceMinLevel: LogLevel.LogLevel;
}) => config.traceTimingEnabled && LogLevel.isGreaterThanOrEqualTo(config.traceMinLevel, "Debug");
