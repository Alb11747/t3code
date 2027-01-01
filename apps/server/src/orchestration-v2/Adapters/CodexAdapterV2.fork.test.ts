import { assert, describe, it } from "@effect/vitest";
import * as CodexAdapterV2 from "./CodexAdapter.ts";
describe("CodexAdapterV2 thread config", () => {
  it("disables both native generations only under restriction", () => {
    for (const restrictNative of [false, true]) {
      const { config } = CodexAdapterV2.codexThreadRuntimeParams({
        threadId: null,
        mcpSession: undefined,
        backgroundCompaction: false,
        lateBackgroundCompaction: false,
        mcpToolRefresh: false,
        restrictNative,
      });
      for (const key of ["features.multi_agent", "features.multi_agent_v2"])
        assert.equal(config[key], restrictNative ? false : undefined);
    }
  });
  it("uses the native context limit without speculative compaction", () => {
    const { config } = CodexAdapterV2.codexThreadRuntimeParams({
      threadId: null,
      mcpSession: undefined,
      modelSelection: { model: "gpt-6-astra" },
      backgroundCompaction: false,
      lateBackgroundCompaction: false,
      mcpToolRefresh: false,
      runtimePolicy: {
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: null,
        compactionLimits: { reminder: 250_000, autoCompact: 300_000, provider: "off" },
      },
    });
    assert.isUndefined(config.model_auto_compact_token_limit);
    assert.isFalse(config["features.async_compaction"]);
    assert.equal(config.model_post_turn_compact_threshold_percent, 0);
  });

  it("sends only the provider limit as model_auto_compact_token_limit", () => {
    const { config } = CodexAdapterV2.codexThreadRuntimeParams({
      threadId: null,
      mcpSession: undefined,
      modelSelection: { model: "gpt-6-astra" },
      backgroundCompaction: false,
      lateBackgroundCompaction: false,
      mcpToolRefresh: false,
      runtimePolicy: {
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: null,
        compactionLimits: { reminder: 120_000, autoCompact: 250_000, provider: 300_000 },
      },
    });
    assert.equal(config.model_auto_compact_token_limit, 300_000);
    assert.equal(CodexAdapterV2.nativeCompactLimitFromConfig(config), 300_000);
    assert.isNull(CodexAdapterV2.nativeCompactLimitFromConfig({}));
  });
});
