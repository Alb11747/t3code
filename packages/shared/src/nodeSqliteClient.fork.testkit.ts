import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import type * as SqlError from "effect/sql/SqlError";
export function runNodeSqliteClientForkSuite<E>(
  withUnavailableReader: (
    run: (
      read: Effect.Effect<unknown, SqlError.SqlError, SqlClient.SqlClient>,
      workers: () => number,
      lines: Queue.Queue<ReadonlyArray<unknown>>,
    ) => Effect.Effect<void, SqlError.SqlError, SqlClient.SqlClient>,
  ) => Effect.Effect<void, E>,
) {
  it.effect("backs off a reader that never starts without logging each retry", () =>
    withUnavailableReader((connection, workers, lines) =>
      Effect.gen(function* () {
        const read = yield* Effect.forkChild(connection, { startImmediately: true });
        yield* TestClock.adjust("10 seconds");
        assert.deepEqual(yield* Fiber.join(read), { count: 1, connection: ["writer"] });

        const startedBefore = workers();
        // Each retry waits 10 s for startup; the gaps between them double from 1 s up to a minute.
        yield* TestClock.adjust("10 minutes");
        assert.equal(workers() - startedBefore, 12);
        // The unavailable warning and the first read's slow-statement warning.
        assert.equal(Queue.sizeUnsafe(lines), 2);
      }),
    ),
  );
}
