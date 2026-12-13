import type { ThreadForkServiceFixtures } from "./ThreadForkService.test.ts";
import { assert, it } from "@effect/vitest";
import { CommandId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

export function runThreadForkServiceForkSuite({
  makeSourceRun,
  snoozedAt,
  makeSourceProjection,
  makeSourceThread,
  planFork,
}: ThreadForkServiceFixtures) {
  it.effect("clears title regeneration and context notes on forks", () =>
    Effect.gen(function* () {
      const sourceRun = makeSourceRun("completed");
      const titleRegeneration = {
        requestId: CommandId.make("command:fork-source-title"),
        startedAt: snoozedAt,
      };
      const sourceProjection = {
        ...makeSourceProjection(sourceRun),
        thread: {
          ...makeSourceThread(),
          titleRegeneration,
          contextNote: {
            text: "Source purpose",
            mode: "replace" as const,
            author: { kind: "user" as const },
            updatedAt: DateTime.formatIso(snoozedAt),
          },
        },
      };
      const result = yield* planFork(sourceRun, sourceProjection);

      assert.isNull(result.targetThread.titleRegeneration);
      assert.isNull(result.targetThread.contextNote);
      assert.equal(sourceProjection.thread.contextNote.text, "Source purpose");
      assert.deepEqual(sourceProjection.thread.titleRegeneration, titleRegeneration);
    }),
  );
}
