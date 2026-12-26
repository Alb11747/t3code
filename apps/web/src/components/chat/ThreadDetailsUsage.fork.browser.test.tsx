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

it("scales the context and both ticks to a smaller provider limit", async () => {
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
  for (const text of ["Reminder", "150k", "Auto-compact", "300k", "101k / 400k"]) {
    await expect.element(page.getByText(text, { exact: true })).toBeVisible();
  }
  await expect.element(page.getByText("Provider limit")).not.toBeInTheDocument();
  const row = page.getByRole("img", { name: /^Context: 25% used/ });
  expect(row.element().querySelectorAll('[style*="left:"]')).toHaveLength(2);
  expect(row.element().querySelector('[style*="37.5%"]')).not.toBeNull();
  expect(row.element().querySelector('[style*="75%"]')).not.toBeNull();
  await row.hover();
  await expect.element(page.getByText("Full model window: 475k tokens")).toBeVisible();
});

it("marks the reported compaction point without configured limits", async () => {
  await using _screen = await render(
    <ThreadDetailsContext
      usage={{ ...usage, autoCompactThreshold: 190_000 }}
      compactionLimits={null}
    />,
  );
  const row = page.getByRole("img", { name: /^Context:/ });
  const marks = row.element().querySelectorAll('[style*="left:"]');
  expect(marks).toHaveLength(1);
  expect(marks[0]?.getAttribute("style")).toContain("40%");
});

it.each([
  { name: "auto-compact is off", autoCompact: { effective: "off", source: "default" } },
  { name: "both limits coincide", autoCompact: ofRule(200_000) },
  { name: "auto-compact is at the maximum", autoCompact: ofRule(400_000) },
] as const)("marks only the midpoint when $name", async ({ autoCompact }) => {
  await using _screen = await render(
    <ThreadDetailsContext
      usage={usage}
      compactionLimits={limits({
        reminder: ofRule(200_000),
        autoCompact,
        provider: ofRule(400_000),
      })}
    />,
  );
  const row = page.getByRole("img", { name: /^Context:/ });
  const marks = row.element().querySelectorAll('[style*="left:"]');
  expect(marks).toHaveLength(1);
  expect(marks[0]?.getAttribute("style")).toContain("50%");
});

it.each([
  { effective: "off", value: "off" },
  { effective: 500_000, value: "500k" },
] as const)(
  "keeps the model window for provider limit $effective",
  async ({ effective, value }) => {
    await using _screen = await render(
      <ThreadDetailsContext
        usage={usage}
        compactionLimits={limits({ provider: { effective, source: "thread", saved: effective } })}
      />,
    );
    await expect.element(page.getByText("101k / 475k")).toBeVisible();
    await expect.element(page.getByText("Provider limit")).toBeVisible();
    await expect.element(page.getByText(value, { exact: true })).toBeVisible();
  },
);

it("fills the bar without clipping the token count above the provider limit", async () => {
  await using _screen = await render(
    <ThreadDetailsContext
      usage={{ ...usage, usedTokens: 410_000 }}
      compactionLimits={limits({ provider: ofRule(400_000) })}
    />,
  );
  await expect.element(page.getByText("410k / 400k")).toBeVisible();
  const row = page.getByRole("img", { name: /^Context: 100% used/ });
  expect(row.element().querySelector('.bg-error[style*="100%"]')).not.toBeNull();
});

it("warns where the provider's limit would interrupt a turn", async () => {
  await using _screen = await render(
    <ThreadDetailsContext
      usage={usage}
      compactionLimits={limits({ autoCompact: ofRule(300_000), provider: ofRule(250_000) }, true)}
    />,
  );
  await page.getByText("Context", { exact: true }).hover();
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
