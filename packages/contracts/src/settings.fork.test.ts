import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import {
  ClaudeSettings,
  globalIdleCompaction,
  DEFAULT_SERVER_SETTINGS,
  IDLE_COMPACTION_DEFAULT_COMPACTS_AT_TOKENS,
  idleCompactionTiersOf,
  ServerSettings,
} from "./settings.ts";

const decodeServerSettings = Schema.decodeUnknownSync(ServerSettings);

describe("idle compaction continuation", () => {
  // The model's expected Opus minimums per tier and compaction point, to within rounding.
  it.each([
    [undefined, 120_000, 153_000, 587_000],
    [140_000, 88_000, 101_000, 244_000],
    [260_000, 101_000, 121_000, 364_000],
    [IDLE_COMPACTION_DEFAULT_COMPACTS_AT_TOKENS, 114_000, 142_000, 509_000],
  ])("an Opus thread compacting at %s has its minimums", (compactsAt, waiting, open, settled) => {
    const tiers = idleCompactionTiersOf(DEFAULT_SERVER_SETTINGS, "claude-opus-5-5", compactsAt);
    expect(Math.abs(tiers.waiting.minTokens - waiting)).toBeLessThanOrEqual(1_000);
    expect(Math.abs(tiers.open.minTokens - open)).toBeLessThanOrEqual(1_000);
    expect(Math.abs(tiers.settled.minTokens - settled)).toBeLessThanOrEqual(1_000);
  });

  // Incident: on Dec 10, 2026, the main coordinator (thread e2bff553) idled at about 101K in the
  // waiting tier and kept its cache to expiry, because only the cold rewrite counted (~121K).
  it("compacts the Dec 10 coordinator at 101K once its 140K compaction point counts", () => {
    const waiting = (compactsAt?: number) =>
      idleCompactionTiersOf(DEFAULT_SERVER_SETTINGS, "opus", compactsAt).waiting.minTokens;
    expect(101_000).toBeGreaterThanOrEqual(waiting(140_000));
    expect(101_000).toBeLessThan(waiting());
  });

  it("counts only the rewrite when the compaction point is at or below the compacted size", () => {
    const rewriteOnly = idleCompactionTiersOf(DEFAULT_SERVER_SETTINGS, "opus");
    expect(idleCompactionTiersOf(DEFAULT_SERVER_SETTINGS, "opus", 68_000)).toEqual(rewriteOnly);
    expect(idleCompactionTiersOf(DEFAULT_SERVER_SETTINGS, "opus", 50_000)).toEqual(rewriteOnly);
  });

  it("keeps a saved tier minimum over the computed one", () => {
    const settings = decodeServerSettings({ idleCompactionWaiting: { minTokens: 150_000 } });
    expect(idleCompactionTiersOf(settings, "opus", 140_000).waiting.minTokens).toBe(150_000);
  });
});
const decodeClaudeSettings = Schema.decodeUnknownSync(ClaudeSettings);

describe("ClaudeSettings compatibility", () => {
  it("ignores the retired cold-compaction option in saved settings", () => {
    expect(
      decodeClaudeSettings({ binaryPath: "/opt/claude", uncachedColdCompaction: true }),
    ).toEqual(decodeClaudeSettings({ binaryPath: "/opt/claude" }));
  });
});
describe("resolveIdleCompaction", () => {
  it("reads the mode from the legacy switch, in either form servers saved it", () => {
    expect(globalIdleCompaction(decodeServerSettings({ compactIdleThreads: true }))).toBe(
      "beforeCacheExpires",
    );
    expect(globalIdleCompaction(decodeServerSettings({ compactIdleThreads: "off" }))).toBe("off");
    // Fork: compacting before the cache expires is the default.
    expect(globalIdleCompaction(decodeServerSettings({}))).toBe("beforeCacheExpires");
    expect(globalIdleCompaction(decodeServerSettings({ compactIdleThreads: false }))).toBe(
      "onReturn",
    );
  });

  it.each([
    ["claude-opus-5-5", 121_000, 153_000, 587_000],
    ["claude-fable-5-2", 122_000, 155_000, 585_000],
    ["fable[1m]", 122_000, 155_000, 585_000],
    ["claude-sonnet-5-5", 121_000, 153_000, 587_000],
  ])("computes the reuse tier minimums for %s", (model, waiting, open, settled) => {
    expect(idleCompactionTiersOf(DEFAULT_SERVER_SETTINGS, model)).toEqual({
      waiting: { enabled: true, minTokens: waiting },
      open: { enabled: true, minTokens: open },
      settled: { enabled: false, minTokens: settled },
    });
  });

  it("uses custom model rates and preserves tier overrides", () => {
    const settings = decodeServerSettings({
      idleCompactionOpen: { enabled: false },
      idleCompactionSettled: { minTokens: 700_000 },
      idleCompactionCosts: { models: { fable: { cacheWrite: 4, cacheRead: 0.04, output: 10 } } },
    });
    expect(idleCompactionTiersOf(settings, "claude-fable-5-2")).toEqual({
      waiting: { enabled: true, minTokens: 101_000 },
      open: { enabled: false, minTokens: 121_000 },
      settled: { enabled: false, minTokens: 700_000 },
    });
    expect(idleCompactionTiersOf(settings, "opus").open.minTokens).toBe(153_000);
  });

  it("decodes old per-plan costs and retains the other settings", () => {
    const settings = decodeServerSettings({
      idleCompactionCosts: {
        plans: { pro: { cacheWrite: 4, cacheRead: 0.04, output: 10 } },
        summaryTokens: 10_000,
      },
      idleCompactionWaiting: { minTokens: 90_000 },
    });
    expect(settings.idleCompactionCosts).toEqual({ summaryTokens: 10_000 });
    expect(idleCompactionTiersOf(settings, "opus").waiting.minTokens).toBe(90_000);
    expect(idleCompactionTiersOf(settings, "opus").open.minTokens).toBe(153_000);
  });
});
