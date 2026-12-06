import { ProviderInstanceId } from "@t3tools/contracts";
import { EMPTY_TOTALS, type UsageRecord } from "@t3tools/provider-core/server/usage";
import { describe, expect, it } from "@effect/vitest";

import { makeServedUsageModel } from "./servedUsageModel.fork.ts";

const record = (
  model: string,
  timestampMs: number,
  provider: UsageRecord["provider"] = "codex",
): UsageRecord => ({
  provider,
  timestampMs,
  model,
  sessionId: "s",
  totals: EMPTY_TOTALS,
  reportedCostUsd: null,
  speed: "standard",
  dedupeKey: null,
});

const codex = ProviderInstanceId.make("codex");
const claude = ProviderInstanceId.make("claudeAgent");
const native = ProviderInstanceId.make("codex-native");
const file = (instanceId: ProviderInstanceId, records: readonly UsageRecord[]) => ({
  instanceId,
  records,
  tailRecords: [],
});

describe("makeServedUsageModel", () => {
  const aliases = new Map([
    [codex, { "gpt-sol": "gpt-6.2-sol", "gpt-6.1-sol": "gpt-6.2-sol" }],
    [claude, { "claude-fable-5": "claude-fable-5-2" }],
  ]);
  const history = [
    file(codex, [record("gpt-6.1-sol", 100), record("gpt-6.2-sol", 200)]),
    file(claude, [record("claude-fable-5-2", 50, "claude")]),
  ];
  const served = makeServedUsageModel(aliases, history)!;

  it("attributes a family name or retired ID to the model its hub answers it with", () => {
    expect(served(record("gpt-sol", 300), codex).model).toBe("gpt-6.2-sol");
    expect(served(record("gpt-6.1-sol", 250), codex).model).toBe("gpt-6.2-sol");
    expect(served(record("claude-fable-5", 60, "claude"), claude).model).toBe("claude-fable-5-2");
  });

  it("keeps records from before the target was in use on their instance", () => {
    expect(served(record("gpt-6.1-sol", 150), codex).model).toBe("gpt-6.1-sol");
    expect(served(record("gpt-6.1-sol", 200), codex).model).toBe("gpt-6.2-sol");
    const unresolved = makeServedUsageModel(aliases, [
      file(codex, [record("gpt-sol", 1)]),
      file(native, [record("gpt-6.2-sol", 2)]),
    ])!;
    expect(unresolved(record("gpt-sol", 3), codex).model).toBe("gpt-sol");
  });

  it("leaves unidentified and native records intact, including their original rate model", () => {
    const withRate = {
      ...record("gpt-sol", 300),
      rateModel: "native-rate",
      reportedCostUsd: 1,
    };
    expect(served(withRate, undefined)).toBe(withRate);
    expect(served(withRate, native)).toBe(withRate);
    expect(served(withRate, codex)).not.toHaveProperty("rateModel");
  });

  it("keeps different alias targets for two hubs with the same driver", () => {
    const backup = ProviderInstanceId.make("codex-backup");
    const mapped = makeServedUsageModel(
      new Map([
        [codex, { "gpt-sol": "gpt-6.2-sol" }],
        [backup, { "gpt-sol": "gpt-6.1-sol" }],
      ]),
      [...history, file(backup, [record("gpt-6.1-sol", 100)])],
    )!;
    const request = record("gpt-sol", 300);
    expect(mapped(request, codex).model).toBe("gpt-6.2-sol");
    expect(mapped(request, backup).model).toBe("gpt-6.1-sol");
    expect(mapped(request, undefined)).toBe(request);
  });

  it("is absent without any hub aliases that move a record", () => {
    expect(makeServedUsageModel(new Map(), history)).toBeUndefined();
    const selfOnly = new Map([[codex, { "gpt-6.2-sol": "gpt-6.2-sol" }]]);
    expect(makeServedUsageModel(selfOnly, history)).toBeUndefined();
  });
});
