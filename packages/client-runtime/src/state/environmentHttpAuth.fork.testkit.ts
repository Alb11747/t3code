import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as TestClock from "effect/testing/TestClock";
import * as RpcHttp from "../rpc/http.ts";
import { fetchEnvironmentThreadHistoryPage } from "./threadHistoryHttp.ts";

export function runEnvironmentHttpAuthForkSuite({
  makeHarness,
}: {
  makeHarness: (reply: (requestNumber: number) => Promise<Response>) => {
    input: Omit<Parameters<typeof fetchEnvironmentThreadHistoryPage>[0], "threadId" | "cursor">;
    httpLayer: ReturnType<typeof RpcHttp.layerRemoteHttpClient>;
  };
}) {
  it.effect("waits 30 seconds for an older thread history page before timing out", () =>
    Effect.gen(function* () {
      const requests = yield* Queue.unbounded<number>();
      const harness = makeHarness((requestNumber) => {
        Queue.offerUnsafe(requests, requestNumber);
        return new Promise<Response>(() => {});
      });
      const load = yield* fetchEnvironmentThreadHistoryPage({
        ...harness.input,
        threadId: ThreadId.make("thread-slow-history"),
        cursor: "older-page",
      }).pipe(Effect.provide(harness.httpLayer), Effect.forkChild({ startImmediately: true }));

      yield* Queue.take(requests);
      yield* TestClock.adjust("29 seconds");
      expect(load.pollUnsafe()).toBeUndefined();
      yield* TestClock.adjust("1 second");

      expect(yield* Fiber.await(load)).toMatchObject({
        _tag: "Failure",
        cause: {
          reasons: [{ error: { _tag: "RemoteEnvironmentAuthTimeoutError", timeoutMs: 30_000 } }],
        },
      });
    }),
  );
}
