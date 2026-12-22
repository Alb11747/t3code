import { assert, describe, it } from "@effect/vitest";
import { upgradeCompactionArguments } from "./compactionLimits.fork.ts";

// Older linked environments still send these names, and so do agents repeating an older call.
describe("older compaction limit arguments", () => {
  it("reads the threshold, under either name, as the reminder alone", () => {
    for (const name of ["compactionThreshold", "autoCompactLimit"]) {
      assert.deepEqual(upgradeCompactionArguments({ threadId: "t", [name]: 150_000 }), {
        threadId: "t",
        compactionLimits: { reminder: 150_000 },
      });
    }
  });

  it("reads Codex's native limit as the provider's, and keeps null as a clear", () => {
    assert.deepEqual(
      upgradeCompactionArguments({
        compactionThreshold: null,
        codexNativeAutoCompactLimit: 300_000,
      }),
      { compactionLimits: { reminder: null, provider: 300_000 } },
    );
  });

  it("upgrades a delegation's target and each created thread's", () => {
    const target = { environmentId: "e", autoCompactLimit: 150_000 };
    const upgraded = { environmentId: "e", compactionLimits: { reminder: 150_000 } };
    assert.deepEqual(upgradeCompactionArguments({ task: "x", target }), {
      task: "x",
      target: upgraded,
    });
    assert.deepEqual(upgradeCompactionArguments({ threads: [{ target }, { prompt: "y" }] }), {
      threads: [{ target: upgraded }, { prompt: "y" }],
    });
  });

  it("lets a new value win and leaves other calls alone", () => {
    assert.deepEqual(
      upgradeCompactionArguments({
        compactionThreshold: 150_000,
        compactionLimits: { reminder: 200_000, autoCompact: "off" },
      }),
      { compactionLimits: { reminder: 200_000, autoCompact: "off" } },
    );
    const untouched = { threadId: "t", compactionLimits: { provider: 400_000 } };
    assert.strictEqual(upgradeCompactionArguments(untouched), untouched);
  });
});
