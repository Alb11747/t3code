// oxlint-disable effecttsgo/node-builtin-import -- The block under test is a synchronous process call.
import * as NodeChildProcess from "node:child_process";

import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import * as EventLoopStallStack from "./EventLoopStallStack.fork.ts";

function blockOnChildProcess() {
  NodeChildProcess.execFileSync(process.execPath, ["-e", "setTimeout(() => {}, 1000)"]);
}

function runAfterTheBlock() {
  let sum = 0;
  for (let index = 0; index < 1_000_000; index += 1) sum += Math.sqrt(index);
  return sum;
}

describe("EventLoopStallStack", () => {
  it.live("names the function that blocked in a system call, not the one after it", () =>
    Effect.gen(function* () {
      const takeStacks = yield* EventLoopStallStack.start({ minStallMs: 500, sampleMs: 20 });
      blockOnChildProcess();
      runAfterTheBlock();

      const [main] = (yield* takeStacks) ?? [];
      const frames = main?.frames ?? [];
      const blocker = frames.findIndex((frame) => frame.startsWith("blockOnChildProcess "));
      assert.isAbove(blocker, 0, frames.join("\n"));
      assert.match(
        frames[blocker] ?? "",
        /^blockOnChildProcess observability\/EventLoopStallStack\.fork\.test\.ts:\d+$/,
      );
      assert.isTrue(frames.some((frame) => frame.startsWith("execFileSync ")));
      assert.isFalse(frames.some((frame) => frame.startsWith("runAfterTheBlock ")));

      assert.isUndefined(yield* takeStacks);
    }).pipe(Effect.scoped),
  );
});
