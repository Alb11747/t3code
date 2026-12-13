import { assert, describe, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as ClaudeAdapterV2 from "./ClaudeAdapterV2.ts";
describe("ClaudeAdapterV2 runtime query policy", () => {
  it("turns a thread's auto-compact limit into a window capped at the model's", () => {
    // Claude compacts 33,000 tokens short of its window.
    assert.equal(ClaudeAdapterV2.claudeAutoCompactWindow(250_000, 1_000_000), 283_000);
    assert.equal(ClaudeAdapterV2.claudeAutoCompactWindow(900_000, 200_000), 200_000);
    // Claude Code's own floor, and its ceiling when the model's window is unknown.
    assert.equal(ClaudeAdapterV2.claudeAutoCompactWindow(50_000, 200_000), 100_000);
    assert.equal(ClaudeAdapterV2.claudeAutoCompactWindow(2_000_000, null), 1_000_000);
    assert.isUndefined(ClaudeAdapterV2.claudeAutoCompactWindow(undefined, 200_000));
  });
});
describe("ClaudeAdapterV2 context usage", () => {
  it("refreshes a fully cached request using the native session's earlier TTL", () => {
    const start = DateTime.makeUnsafe("2026-12-05T12:00:00Z");
    const cacheHit = {
      input_tokens: 20,
      cache_read_input_tokens: 5_000,
      cache_creation_input_tokens: 0,
      cache_creation: { ephemeral_5m_input_tokens: 0, ephemeral_1h_input_tokens: 0 },
    };
    const updatedAt = "2026-12-05T12:01:00.000Z";
    const previousTtl = 5 * 60_000;
    assert.include(
      ClaudeAdapterV2.claudeProviderTurnTokenUsage(
        cacheHit,
        null,
        updatedAt,
        "",
        start,
        previousTtl,
      ),
      { promptCacheTtlMs: previousTtl, promptCacheExpiresAt: "2026-12-05T12:05:00.000Z" },
    );
    assert.notProperty(
      ClaudeAdapterV2.claudeProviderTurnTokenUsage(cacheHit, null, updatedAt, "", start),
      "promptCacheExpiresAt",
    );
  });
});
describe("ClaudeAdapterV2 context usage", () => {
  it("dates the shortest cache expiry from the request start", () => {
    const usage = ClaudeAdapterV2.claudeProviderTurnTokenUsage(
      {
        input_tokens: 1,
        output_tokens: 1,
        cache_creation: { ephemeral_1h_input_tokens: 200, ephemeral_5m_input_tokens: 300 },
      },
      null,
      "2026-08-29T00:03:00.000Z",
      "",
      DateTime.makeUnsafe("2026-08-29T00:00:00.000Z"),
    );
    assert.strictEqual(usage.promptCacheExpiresAt, "2026-08-29T00:05:00.000Z");
  });
});
