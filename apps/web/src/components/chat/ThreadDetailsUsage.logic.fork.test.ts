import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { describe, expect, it } from "vite-plus/test";
import { resolveThreadHttpQuotas } from "./ThreadDetailsUsage.logic";
const checkedAt = "2026-10-30T11:59:00.000Z";

describe("resolveThreadHttpQuotas", () => {
  it("shows the shorter window first and retains full quota labels and reading metadata", () => {
    const antigravity = ProviderInstanceId.make("antigravity");
    const weekly = {
      id: "gemini-7d",
      kind: "weekly",
      label: "Gemini · Weekly",
      usedPercent: 17,
    } as const;
    const session = {
      id: "gemini-5h",
      kind: "session",
      label: "Gemini · Five hour",
      usedPercent: 0,
    } as const;
    const readAt = "2026-11-26T15:25:45.000Z";
    const source: UsageLimitSourceSnapshot = {
      id: UsageLimitSourceId.make("quota"),
      kind: "http",
      label: "Quota server",
      checkedAt,
      accounts: [],
      quotaAccounts: [
        {
          id: "agy",
          label: "Antigravity",
          providerInstanceId: antigravity,
          readAt,
          windows: [weekly, session],
        },
      ],
    };
    expect(resolveThreadHttpQuotas(antigravity, [source])).toEqual([
      { key: '["quota","agy","gemini-5h"]', accountLabel: "Antigravity", readAt, window: session },
      { key: '["quota","agy","gemini-7d"]', accountLabel: "Antigravity", readAt, window: weekly },
    ]);
  });
});
