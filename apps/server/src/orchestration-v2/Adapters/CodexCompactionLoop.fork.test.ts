import { describe, expect, it } from "@effect/vitest";

import {
  codexCatalogModel,
  codexCatalogToolsInvalid,
  makeCompactionLoopTracker,
} from "./CodexCompactionLoop.fork.ts";

const WINDOW = 258_400;
const MINUTE = 60_000;

// rules.md#compaction-loop, with the numbers from the Windows incident trace.
describe("compaction loop tracker", () => {
  // 2026-12-26 ET: Codex dropped old audio twice in an otherwise healthy turn.
  it("ignores the two short audio checkpoints even above 80% of the window", () => {
    const tracker = makeCompactionLoopTracker();
    tracker.tokenUsage("t", 221_766, WINDOW);
    tracker.compactionCompleted("t", "audio1", 200, {
      startedAtMs: 0,
      beforeTokenCount: 221_915,
      afterTokenCount: 143_673,
    });
    const first = tracker.tokenUsage("t", 221_675, WINDOW);
    tracker.compactionCompleted("t", "audio2", 30_150, {
      startedAtMs: 30_000,
      beforeTokenCount: 221_927,
      afterTokenCount: 143_947,
    });
    const second = tracker.tokenUsage("t", 222_053, WINDOW);
    expect([first.kind, second.kind]).toEqual(["ignored", "ignored"]);
  });

  it("keeps the previous bad compaction across an audio checkpoint", () => {
    const tracker = makeCompactionLoopTracker();
    tracker.compactionCompleted("t", "c1", 0);
    tracker.tokenUsage("t", 239_326, WINDOW);
    tracker.compactionCompleted("t", "audio", 30_150, {
      startedAtMs: 30_000,
      beforeTokenCount: 221_927,
      afterTokenCount: 143_947,
    });
    tracker.tokenUsage("t", 222_053, WINDOW);
    tracker.compactionCompleted("t", "c2", 70_000);
    expect(tracker.tokenUsage("t", 239_574, WINDOW)).toMatchObject({
      kind: "loop",
      evidence: { firstInputTokens: 239_326, intervalMs: 70_000 },
    });
  });

  it("trips once, on the second real request after two bad compactions within ten minutes", () => {
    const tracker = makeCompactionLoopTracker();
    // The estimate arrives with zero input while the compaction is still running.
    expect(tracker.tokenUsage("t", 0, WINDOW).kind).toBe("ignored");
    tracker.compactionCompleted("t", "c1", 0);
    expect(tracker.tokenUsage("t", 0, WINDOW).kind).toBe("ignored");
    expect(tracker.tokenUsage("t", 239_326, WINDOW)).toEqual({ kind: "measured", bad: true });
    // Later requests in the same stretch are not first samples.
    expect(tracker.tokenUsage("t", 250_567, WINDOW).kind).toBe("ignored");
    tracker.compactionCompleted("t", "c2", 70_000);
    tracker.compactionCompleted("t", "c2", 70_000);
    expect(tracker.tokenUsage("t", 0, WINDOW).kind).toBe("ignored");
    expect(tracker.tokenUsage("t", 239_574, WINDOW)).toEqual({
      kind: "loop",
      evidence: {
        firstInputTokens: 239_326,
        secondInputTokens: 239_574,
        window: WINDOW,
        intervalMs: 70_000,
      },
    });
    expect(tracker.tokenUsage("t", 239_574, WINDOW).kind).toBe("ignored");
  });

  it("needs both compactions bad, close together, measured and on the same thread", () => {
    const normal = makeCompactionLoopTracker();
    normal.compactionCompleted("t", "c1", 0);
    normal.tokenUsage("t", 239_326, WINDOW);
    normal.compactionCompleted("t", "c2", MINUTE);
    expect(normal.tokenUsage("t", 116_000, WINDOW)).toEqual({ kind: "measured", bad: false });
    normal.compactionCompleted("t", "c3", 2 * MINUTE);
    expect(normal.tokenUsage("t", 239_000, WINDOW).kind).toBe("measured");

    const slow = makeCompactionLoopTracker();
    slow.compactionCompleted("t", "c1", 0);
    slow.tokenUsage("t", 239_326, WINDOW);
    slow.compactionCompleted("t", "c2", 10 * MINUTE + 1);
    expect(slow.tokenUsage("t", 239_574, WINDOW).kind).toBe("measured");

    const unknownWindow = makeCompactionLoopTracker();
    unknownWindow.compactionCompleted("t", "c1", 0);
    unknownWindow.tokenUsage("t", 239_326, WINDOW);
    unknownWindow.compactionCompleted("t", "c2", MINUTE);
    expect(unknownWindow.tokenUsage("t", 239_574, null).kind).toBe("ignored");
    unknownWindow.compactionCompleted("t", "c3", 2 * MINUTE);
    expect(unknownWindow.tokenUsage("t", 239_574, WINDOW).kind).toBe("measured");

    const unmeasured = makeCompactionLoopTracker();
    unmeasured.compactionCompleted("t", "c1", 0);
    unmeasured.tokenUsage("t", 239_326, WINDOW);
    unmeasured.compactionCompleted("t", "c2", MINUTE);
    unmeasured.compactionCompleted("t", "c3", 2 * MINUTE);
    expect(unmeasured.tokenUsage("t", 239_574, WINDOW).kind).toBe("measured");

    const threads = makeCompactionLoopTracker();
    threads.compactionCompleted("a", "c1", 0);
    threads.tokenUsage("a", 239_326, WINDOW);
    threads.compactionCompleted("b", "c2", MINUTE);
    expect(threads.tokenUsage("b", 239_574, WINDOW).kind).toBe("measured");
    threads.compactionCompleted("a", "c3", MINUTE);
    expect(threads.tokenUsage("a", 239_574, WINDOW).kind).toBe("loop");
  });

  it("treats exactly 80% as normal", () => {
    const tracker = makeCompactionLoopTracker();
    tracker.compactionCompleted("t", "c1", 0);
    tracker.tokenUsage("t", 0.8 * WINDOW, WINDOW);
    tracker.compactionCompleted("t", "c2", MINUTE);
    expect(tracker.tokenUsage("t", 0.8 * WINDOW, WINDOW)).toEqual({ kind: "measured", bad: false });
  });
});

describe("codex catalog model", () => {
  const astra = {
    slug: "gpt-6.3-astra",
    context_window: 272_000,
    effective_context_window_percent: 95,
    tool_mode: "code_mode_only",
    supports_search_tool: true,
    use_responses_lite: true,
  };

  it("sizes the window as Codex does and accepts complete tool metadata", () => {
    const entry = codexCatalogModel({ models: [astra] }, "gpt-6.3-astra");
    expect(entry?.effectiveWindow).toBe(WINDOW);
    expect(codexCatalogToolsInvalid("gpt-6.3-astra", entry!)).toBeUndefined();
    expect(codexCatalogModel({ models: [astra] }, "gpt-6.3-astra", 500_000)?.effectiveWindow).toBe(
      475_000,
    );
  });

  it("refuses a missing model and Astra without its tool support", () => {
    expect(codexCatalogModel({ models: [astra] }, "gpt-7-astra")).toBeUndefined();
    expect(codexCatalogModel(undefined, "gpt-6.3-astra")).toBeUndefined();
    const fallback = codexCatalogModel(
      { models: [{ ...astra, tool_mode: "direct", supports_search_tool: false }] },
      "gpt-6.3-astra",
    );
    expect(codexCatalogToolsInvalid("gpt-6.3-astra", fallback!)).toMatch(/tool support/);
    const bare = codexCatalogModel(
      { models: [{ slug: "gpt-6.3-astra", context_window: 272_000 }] },
      "gpt-6.3-astra",
    );
    expect(codexCatalogToolsInvalid("gpt-6.3-astra", bare!)).toMatch(/lacks tool metadata/);
  });
});
