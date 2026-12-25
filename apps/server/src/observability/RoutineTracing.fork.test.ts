import * as NodeServices from "@effect/platform-node/NodeServices";
import { ORCHESTRATION_V2_WS_METHODS } from "@t3tools/contracts/orchestrationV2";
import { makeLocalFileTracer } from "@t3tools/shared/observability";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Tracer from "effect/Tracer";

import { sampleRoutineSpans, withRoutineRpcSpans } from "./RoutineTracing.fork.ts";

// The test clock never advances, so every span here is fast; only the span ID and the routine
// marker decide what the local file keeps.
const tracedCall = (method: string, keptSpanName?: string) =>
  Effect.gen(function* () {
    const written: Array<string> = [];
    const tracer = yield* makeLocalFileTracer({
      filePath: "unused",
      maxBytes: 1024,
      maxFiles: 1,
      batchWindowMs: 1000,
      sampleRoutineSpans: true,
      sink: {
        filePath: "unused",
        push: (record) => written.push(record.name),
        flush: Effect.void,
        flushSync: () => {},
        close: () => Effect.void,
      },
      delegate: Tracer.make({
        span: (options) => {
          const span = new Tracer.NativeSpan(options);
          // Upstream keeps one routine span in 256: the IDs ending in "00".
          span._spanId = "1".repeat(14) + (options.name === keptSpanName ? "00" : "01");
          return span;
        },
      }),
    });
    yield* Effect.void.pipe(
      Effect.withSpan("ThreadManagementService.getTurnItem"),
      Effect.withSpan(`ws.rpc.${method}`, { root: true }),
      withRoutineRpcSpans(method),
      Effect.provideService(Tracer.Tracer, tracer),
    );
    return written;
  });

describe("RoutineTracing.fork", () => {
  it.effect("samples bulk RPC spans and their children like routine spans", () =>
    Effect.gen(function* () {
      const getTurnItem = ORCHESTRATION_V2_WS_METHODS.getTurnItem;
      assert.deepEqual(yield* tracedCall(getTurnItem), []);
      // The one-in-256 sample still lands, and only for the span it picked.
      assert.deepEqual(yield* tracedCall(getTurnItem, "ThreadManagementService.getTurnItem"), [
        "ThreadManagementService.getTurnItem",
      ]);
      // Other RPCs keep every span.
      assert.deepEqual(yield* tracedCall(ORCHESTRATION_V2_WS_METHODS.getTurnDiff), [
        "ThreadManagementService.getTurnItem",
        `ws.rpc.${ORCHESTRATION_V2_WS_METHODS.getTurnDiff}`,
      ]);
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it("samples routine spans at Debug and above, keeping every span only at Trace", () => {
    const at = (traceMinLevel: "All" | "Trace" | "Debug" | "Info" | "Warn") =>
      sampleRoutineSpans({ traceTimingEnabled: true, traceMinLevel });
    assert.deepEqual(
      [at("All"), at("Trace"), at("Debug"), at("Info"), at("Warn")],
      [false, false, true, true, true],
    );
    // Without timing every span looks instant, so nothing can be told apart as fast.
    assert.isFalse(sampleRoutineSpans({ traceTimingEnabled: false, traceMinLevel: "Info" }));
  });
});
