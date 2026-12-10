import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import {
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
