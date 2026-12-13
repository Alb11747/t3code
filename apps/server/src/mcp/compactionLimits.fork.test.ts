import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { compactionThresholdOf, withWireCompactionThreshold } from "./compactionLimits.fork.ts";

describe("compactionThreshold alias", () => {
  it.effect("accepts either name, or both when they agree, and keeps null as a clear", () =>
    Effect.gen(function* () {
      assert.equal(yield* compactionThresholdOf({ compactionThreshold: 150_000 }), 150_000);
      assert.equal(yield* compactionThresholdOf({ autoCompactLimit: 150_000 }), 150_000);
      assert.equal(
        yield* compactionThresholdOf({ compactionThreshold: 150_000, autoCompactLimit: 150_000 }),
        150_000,
      );
      assert.isNull(yield* compactionThresholdOf({ compactionThreshold: null }));
      assert.isUndefined(yield* compactionThresholdOf({}));
      const failure = yield* Effect.flip(
        compactionThresholdOf({ compactionThreshold: 150_000, autoCompactLimit: 200_000 }),
      );
      assert.equal(failure.code, "invalid_request");
    }),
  );

  it.effect("forwards the alias an older environment reads", () =>
    Effect.gen(function* () {
      assert.deepEqual<unknown>(
        yield* withWireCompactionThreshold({
          threadId: "t",
          compactionThreshold: null,
          codexNativeAutoCompactLimit: 300_000,
        }),
        { threadId: "t", autoCompactLimit: null, codexNativeAutoCompactLimit: 300_000 },
      );
      const untouched = { threadId: "t", autoCompactLimit: 150_000 };
      assert.strictEqual(yield* withWireCompactionThreshold(untouched), untouched);
    }),
  );
});
