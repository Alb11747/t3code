import { assert, describe, it } from "@effect/vitest";
import * as Schema from "effect/Schema";
import { withOlderArguments } from "./compactionLimits.fork.ts";

// Saved instructions and scheduled prompts still say `coordinator`.
describe("the older name of the Priority mark", () => {
  const read = (toolName: string) =>
    Schema.decodeUnknownSync(
      withOlderArguments(toolName, Schema.Record(Schema.String, Schema.Unknown)),
    );

  it("is read as `priority` where threads are launched and configured", () => {
    for (const toolName of ["t3_thread_launch", "t3_thread_configure"]) {
      for (const value of [true, false]) {
        assert.deepEqual(read(toolName)({ coordinator: value }), { priority: value });
        assert.deepEqual(read(toolName)({ priority: value, coordinator: value }), {
          priority: value,
        });
        assert.throws(
          () => read(toolName)({ priority: value, coordinator: !value }),
          /`priority` and its older name `coordinator` have different values/,
        );
      }
      // Clients that fill every optional field send null for the ones they leave out.
      assert.deepEqual(read(toolName)({ priority: null, coordinator: true }), { priority: true });
    }
  });

  it("means nothing to a tool whose `priority` is a message's", () => {
    const send = { priority: "fyi", coordinator: true };
    assert.deepEqual(read("t3_thread_send")(send), send);
  });
});
