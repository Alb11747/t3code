import {
  ProviderInstanceId,
  type ServerProvider,
  type ServerProviderUsageLimits,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";
import { resolveThreadDetailsLimits } from "./ThreadDetailsUsage.logic";

export function runThreadDetailsUsageLogicForkSuite({
  hub,
  instanceId,
  claudeInstance,
  unsupported,
  limitsAt,
  now,
  checkedAt,
}: {
  hub: (
    label: string,
    accounts: readonly { id: string; plan: string; limits: ServerProviderUsageLimits }[],
  ) => UsageLimitSourceSnapshot;
  instanceId: ProviderInstanceId;
  claudeInstance: (usageLimits: ServerProviderUsageLimits) => ServerProvider;
  unsupported: ServerProviderUsageLimits;
  limitsAt: (usedPercent: number) => ServerProviderUsageLimits;
  now: number;
  checkedAt: string;
}) {
  it("shows a partial Ultra hub reading and falls back when the cap is absent", () => {
    const source = (limits: ServerProviderUsageLimits) =>
      hub("Hub", [{ id: "ultra.json", plan: "Claude Ultra", limits }]);
    expect(
      resolveThreadDetailsLimits(
        instanceId,
        null,
        [claudeInstance(unsupported)],
        [source(limitsAt(70))],
        now,
      ),
    ).toMatchObject({
      kind: "pool",
      windows: [{ scopedAccount: { plan: "Claude Ultra" }, remainingPercent: 30 }],
    });
    expect(
      resolveThreadDetailsLimits(
        instanceId,
        null,
        [claudeInstance(unsupported)],
        [source({ checkedAt, windows: [] })],
        now,
      ),
    ).toEqual({ kind: "instance", limits: unsupported });
  });
}
