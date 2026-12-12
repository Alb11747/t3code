import * as NodeServices from "@effect/platform-node/NodeServices";
import { AuthSessionId, ORCHESTRATION_V2_WS_METHODS } from "@t3tools/contracts";
import { makeLocalFileTracer, type TraceRecord } from "@t3tools/shared/observability";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { Headers } from "effect/http";
import { Rpc, RpcMessage } from "effect/rpc";
import type * as RpcMiddleware from "effect/rpc/RpcMiddleware";
import * as Tracer from "effect/Tracer";

import { CONNECTION_OPEN_SPAN_NAME, recordConnectionIdentity } from "./ConnectionIdentity.fork.ts";
import { RpcInstrumentation, rpcInstrumentationLayer } from "./RpcInstrumentation.ts";

const CONNECTION_SPAN_ID = "c".repeat(16);

// Dec 11: a bot session hammered getTurnItem for 40 minutes on a socket that never closed, and
// routine sampling kept 1 in 256 of those calls; neither its RPC spans nor anything else written
// named the client. The open span must land at once and survive sampling, and every kept call
// must join to it.
const traceConnection = (keptRpcSpans: number) =>
  Effect.gen(function* () {
    const written: Array<TraceRecord> = [];
    let rpcSpans = 0;
    const tracer = yield* makeLocalFileTracer({
      filePath: "unused",
      maxBytes: 1024,
      maxFiles: 1,
      batchWindowMs: 1000,
      sampleRoutineSpans: true,
      sink: {
        filePath: "unused",
        push: (record) => written.push(record),
        flush: Effect.void,
        flushSync: () => {},
        close: () => Effect.void,
      },
      delegate: Tracer.make({
        span: (options) => {
          const span = new Tracer.NativeSpan(options);
          if (options.name === "http.server GET") span._spanId = CONNECTION_SPAN_ID;
          // Routine sampling keeps span IDs ending in "00".
          if (options.name.startsWith("ws.rpc.")) {
            span._spanId = "1".repeat(14) + (rpcSpans++ < keptRpcSpans ? "00" : "01");
          }
          return span;
        },
      }),
    });
    const instrument = yield* RpcInstrumentation;
    const call = instrument(Effect.succeed({} as RpcMiddleware.SuccessValue), {
      client: new Rpc.ServerClient(0),
      requestId: RpcMessage.RequestId("1"),
      remoteParentSpan: undefined,
      rpc: Rpc.make(ORCHESTRATION_V2_WS_METHODS.getTurnItem),
      payload: undefined,
      headers: Headers.empty,
    });
    // Records are pushed when a span ends; the connection span is left open like a live socket.
    yield* Effect.gen(function* () {
      yield* recordConnectionIdentity(
        {
          sessionId: AuthSessionId.make("session-1"),
          subject: "mcp-client",
          method: "bearer-access-token",
          clientLabel: "minimal-history-backup",
        },
        { surface: "web" },
      );
      yield* Effect.scoped(call);
      yield* Effect.scoped(call);
    }).pipe(Effect.withSpan("http.server GET"), Effect.provideService(Tracer.Tracer, tracer));
    return written;
  }).pipe(Effect.provide([rpcInstrumentationLayer, NodeServices.layer]));

describe("ConnectionIdentity.fork", () => {
  it.effect("names the client before the socket closes, even when every call is sampled out", () =>
    Effect.gen(function* () {
      const written = yield* traceConnection(0);
      const open = written.filter((record) => record.name !== "http.server GET");
      assert.deepEqual(
        open.map((record) => record.name),
        [CONNECTION_OPEN_SPAN_NAME],
      );
      assert.strictEqual(open[0]?.parentSpanId, CONNECTION_SPAN_ID);
      assert.deepInclude(open[0]?.attributes, {
        "t3.auth.session_id": "session-1",
        "t3.auth.subject": "mcp-client",
        "t3.auth.method": "bearer-access-token",
        "t3.auth.label": "minimal-history-backup",
        "t3.client.surface": "web",
      });
    }),
  );

  it.effect("joins each kept RPC span to the open span through its connection link", () =>
    Effect.gen(function* () {
      const written = yield* traceConnection(2);
      const open = written.find((record) => record.name === CONNECTION_OPEN_SPAN_NAME);
      const calls = written.filter((record) => record.name.startsWith("ws.rpc."));
      assert.strictEqual(calls.length, 2);
      for (const call of calls) {
        assert.isUndefined(call.parentSpanId);
        assert.deepEqual(
          call.links.map((link) => link.spanId),
          [open?.parentSpanId],
        );
        // The identity lives once on the open span, not on every call.
        assert.isFalse(Object.keys(call.attributes).some((key) => key.startsWith("t3.auth.")));
      }
    }),
  );
});
