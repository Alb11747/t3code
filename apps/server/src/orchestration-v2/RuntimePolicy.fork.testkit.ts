import type { ForkFixtures } from "./RuntimePolicy.test.ts";
import { assert } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as RuntimePolicy from "./RuntimePolicy.ts";
export function runAutoCompactLimit({
  it,
  makeThread,
  modelSelection,
}: Pick<ForkFixtures, "it" | "makeThread" | "modelSelection">) {
  it.effect("carries the thread's auto-compact limit to the provider", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const now = yield* DateTime.now;
      const limitFor = (autoCompactLimit: number | null) =>
        policy
          .resolve({
            thread: makeThread({ now, worktreePath: null, autoCompactLimit }),
            modelSelection,
          })
          .pipe(Effect.map((resolved) => resolved.autoCompactLimit));
      assert.equal(yield* limitFor(250_000), 250_000);
      assert.isUndefined(yield* limitFor(null));
    }),
  );
}
