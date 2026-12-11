/**
 * Fork: keep routine spans from flooding the local server trace file.
 *
 * Upstream samples fast, successful routine spans (SQLite statements and spans marked
 * `t3.trace.routine`) to one in 256 in `server.trace.ndjson`, but only at the default
 * `Info` trace level. A desktop install running at `T3CODE_TRACE_MIN_LEVEL=Debug` wrote every
 * span instead: in a December 2026 sample about 15 MB a minute, so the plain rotation (that
 * install overrode it to ten 10 MB files) plus the archive held barely an hour and incident
 * evidence rotated away. Two changes fix that:
 *
 * - Routine sampling stays on at `Debug`. Only `Trace` (or `All`) keeps every routine span, as
 *   the explicit "record everything" level. Slow, failed and evented spans are always kept.
 * - RPCs the web client sends in bulk are routine. `orchestration.getTurnItem` (one call per
 *   collapsed or pending turn item, tens a second while a long thread is open) made about 55%
 *   of the sample's bytes through its five-span chain.
 *
 * On that sample the two together cut the file's growth from about 15 MB a minute to about 3.
 */
import { ORCHESTRATION_V2_WS_METHODS } from "@t3tools/contracts";
import { routineSpan } from "@t3tools/shared/routineSpan";
import * as Effect from "effect/Effect";
import * as LogLevel from "effect/LogLevel";

/** WebSocket RPC methods whose spans (and their descendants) count as routine. */
export const ROUTINE_RPC_METHODS: ReadonlySet<string> = new Set([
  ORCHESTRATION_V2_WS_METHODS.getTurnItem,
]);

/**
 * Marks the RPC span and every span under it routine for a bulk method. The annotation reaches
 * the handler's child spans too, so the service and SQLite spans of one call are sampled alike.
 * It also reaches fibers the handler forks; wrap shared work started there (a cache fill other
 * callers reuse) in `withoutRoutineSpans` if its fast spans matter as evidence.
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
