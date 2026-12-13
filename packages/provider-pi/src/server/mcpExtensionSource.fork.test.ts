import { assert, describe, it } from "@effect/vitest";
import { loadMcpBridge } from "./mcpBridge.testkit.ts";

describe("Pi orchestration prompt section", () => {
  it("adds a stable section without overriding the prompt or skipping discovery", async () => {
    const bridge = await loadMcpBridge({ modern: true, toolSearchAvailable: true });
    const hook = bridge.handlers.get("before_agent_start")!;
    const sections: Record<string, string> = { existing: "keep me" };
    const event = { systemPrompt: "base", systemPromptOptions: { sections } };
    const ctx = { model: { api: "openai-completions" }, ui: { notify: assert.fail } };

    assert.isUndefined(await hook(event, ctx));
    assert.include(
      sections.t3_code_runtime,
      "Link every other file you cite or produce by its absolute path",
    );
    assert.include(sections.t3_code_runtime, "[http.ts:42](/abs/path/http.ts:42)");
    assert.include(sections.t3_code_orchestration, "orchestrator_capabilities");
    assert.equal(event.systemPrompt, "base");
    assert.include(bridge.getActiveTools(), "mcp__t3-code__preview_snapshot");

    const guidance = sections.t3_code_orchestration!;
    assert.isUndefined(await hook(event, ctx));
    assert.deepEqual(event.systemPromptOptions.sections, {
      existing: "keep me",
      t3_code_runtime: sections.t3_code_runtime!,
      t3_code_orchestration: guidance,
    });
  });
});
