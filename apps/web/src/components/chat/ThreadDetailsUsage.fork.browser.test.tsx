import type { ContextWindowSnapshot } from "@t3tools/client-runtime/state/context-window";
import type { ResolvedCompactionLimits } from "@t3tools/contracts/compactionLimits.fork";
import { expect, it } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { render } from "../../../test/render";
import { ThreadDetailsContext } from "./ThreadDetailsUsage";

const usage: ContextWindowSnapshot = {
  usedTokens: 101_000,
  totalProcessedTokens: null,
  maxTokens: 475_000,
  remainingTokens: 374_000,
  usedPercentage: 21.3,
  remainingPercentage: 78.7,
  inputTokens: null,
  cachedInputTokens: null,
  outputTokens: null,
  reasoningOutputTokens: null,
  lastUsedTokens: null,
  lastInputTokens: null,
  lastCachedInputTokens: null,
  lastOutputTokens: null,
  lastReasoningOutputTokens: null,
  toolUses: null,
  durationMs: null,
  compactsAutomatically: true,
  autoCompactThreshold: null,
  cost: null,
  updatedAt: "2026-11-26T00:00:00.000Z",
};

const limits = (
  fields: Partial<ResolvedCompactionLimits>,
  providerCompactsFirst = false,
): ResolvedCompactionLimits => ({
  reminder: { effective: 200_000, source: "default" },
  autoCompact: { effective: "off", source: "default" },
  provider: { effective: "off", source: "default" },
  providerCompactsFirst,
  ...fields,
});
const ofRule = (effective: number) =>
  ({ effective, source: "rule", match: { threadType: "coordinator" } }) as const;

it("shows each limit a rule or the thread sets beside its context", async () => {
  await using _screen = await render(
    <ThreadDetailsContext
      usage={usage}
      compactionLimits={limits({
        reminder: { saved: 150_000, effective: 150_000, source: "thread" },
        autoCompact: ofRule(300_000),
        provider: ofRule(400_000),
      })}
    />,
  );
  for (const text of ["Reminder", "150k", "Auto-compact", "300k", "Provider limit", "400k"]) {
    await expect.element(page.getByText(text, { exact: true })).toBeVisible();
  }
});

it("warns where the provider's limit would interrupt a turn", async () => {
  await using _screen = await render(
    <ThreadDetailsContext
      usage={usage}
      compactionLimits={limits({ autoCompact: ofRule(300_000), provider: ofRule(250_000) }, true)}
    />,
  );
  await page.getByText("Provider limit", { exact: true }).hover();
  await expect.element(page.getByText(/reached before auto-compact/)).toBeVisible();
});

it.each([
  { name: "window is smaller", window: { maxTokens: 258_400 } },
  { name: "provider reports an earlier point", window: { autoCompactThreshold: 167_000 } },
])("warns that auto-compact is out of reach when the $name", async ({ window }) => {
  await using _screen = await render(
    <ThreadDetailsContext
      usage={{ ...usage, ...window }}
      compactionLimits={limits({ autoCompact: ofRule(300_000), provider: ofRule(400_000) })}
    />,
  );
  await page.getByText("Auto-compact", { exact: true }).hover();
  await expect.element(page.getByText(/compacts by itself before this size/)).toBeVisible();
});

it("shows no limit row for a thread that only follows defaults", async () => {
  await using _screen = await render(
    <ThreadDetailsContext usage={usage} compactionLimits={limits({})} />,
  );
  await expect.element(page.getByText("Context")).toBeVisible();
  await expect.element(page.getByText("Reminder")).not.toBeInTheDocument();
});
