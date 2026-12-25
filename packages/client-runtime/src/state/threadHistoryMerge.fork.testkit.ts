import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2ProjectedTurnItem } from "@t3tools/contracts/orchestrationV2";
import { expect, it } from "@effect/vitest";
import { v2Projection } from "./orchestrationV2TestFixtures.ts";
import { mergeOlderHistoryIntoProjection } from "./threadHistoryMerge.ts";
import { canForkProjectedCompactionItem } from "./threadWorkflows.ts";
import { resolveV2ItemSupport } from "./itemSupport.ts";

export function runThreadHistoryMergeForkSuite({
  row,
}: {
  row: (index: number) => OrchestrationV2ProjectedTurnItem & {
    item: Extract<OrchestrationV2ProjectedTurnItem["item"], { type: "command_execution" }>;
  };
}) {
  it("keeps older compactions forkable after paging without source control records", () => {
    const recent = row(2);
    const compact: OrchestrationV2ProjectedTurnItem = {
      ...row(0),
      item: {
        ...row(0).item,
        type: "compaction",
        driver: ProviderDriverKind.make("codex"),
        runId: "old-run" as never,
      },
      compactionForkSupport: {
        runStatus: "completed",
        nativeTurnRef: {
          driver: ProviderDriverKind.make("codex"),
          strength: "strong",
          nativeId: "native:old",
        },
      },
    };
    const projection = mergeOlderHistoryIntoProjection(
      {
        ...v2Projection,
        runs: [],
        providerTurns: [],
        providerSessions: [],
        turnItems: [recent.item],
        visibleTurnItems: [recent],
      },
      [compact],
    );
    const projectedItem = projection.visibleTurnItems[0]!;
    const support = resolveV2ItemSupport(projection, compact.sourceItemId);
    expect(support.run).toBeNull();
    expect(canForkProjectedCompactionItem({ projectedItem, support })).toBe(true);
  });
}
