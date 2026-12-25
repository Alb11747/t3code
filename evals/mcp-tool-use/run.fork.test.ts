import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { assert, it } from "@effect/vitest";

import { gradeSample } from "./run.ts";

it("grades a bare uuid as the mcp thread it ends, as T3 resolves it", () => {
  const threadId = ThreadId.make("mcp:11111111-1111-4111-8111-111111111111");
  const environmentId = EnvironmentId.make("eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee");
  const passes = (address: string) =>
    gradeSample(
      { calls: [{ tool: "t3_thread_send", threadAddress: { threadId, environmentId } }] },
      {
        calls: [{ step: 0, tool: "t3_thread_send", input: { threadId: address } }],
        text: "",
        stopReason: "end_turn",
        linked: [],
      },
    ).every((check) => check.pass);
  assert.isTrue(passes("11111111-1111-4111-8111-111111111111"));
  assert.isTrue(passes("11111111-1111-4111-8111-111111111111".toUpperCase()));
  assert.isFalse(passes("22222222-2222-4222-8222-222222222222"));
  assert.isFalse(passes("11111111"));
});
