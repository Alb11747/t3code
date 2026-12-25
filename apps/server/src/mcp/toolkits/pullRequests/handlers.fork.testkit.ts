import type { PullRequestLinksFixtures } from "./handlers.test.ts";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";
export function runPullRequestLinks({ makeHarness, makeThread }: PullRequestLinksFixtures) {
  it.effect("links through a bare trailing UUID and through a short ID", () =>
    Effect.gen(function* () {
      const bareId = ThreadId.make("5d0b4a3e-8c1f-4a52-9d37-2f6c7e1b9a04");
      const threadId = ThreadId.make(`mcp:${bareId}`);
      const url = "https://github.com/t3tools/t3code/pull/123";

      for (const address of [bareId, ThreadId.make(bareId.slice(0, 8))]) {
        const harness = yield* makeHarness({ thread: { ...makeThread([]), id: threadId } });
        const result = yield* harness.call("link_pull_request", { threadId: address, url });
        expect(result).toMatchObject({ number: 123, alreadyLinked: false });
        expect(yield* Ref.get(harness.commands)).toMatchObject([
          { type: "thread.pull-request.link", threadId, number: 123 },
        ]);
      }
    }),
  );
}
