import {
  type CompactionRule,
  DEFAULT_COMPACTION_RULES,
} from "@t3tools/contracts/compactionLimits.fork";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import { ruleCompactsDuringTurn, ruleFromDraft, type RuleDraft } from "./compactionRules.fork.ts";

const unset = { mode: "unset", tokens: "" } as const;
const tokens = (value: string) => ({ mode: "tokens", tokens: value }) as const;
const draft = (fields: Partial<RuleDraft["limits"]>, match: RuleDraft["match"] = {}) => ({
  match,
  limits: { reminder: unset, autoCompact: unset, provider: unset, ...fields },
});

describe("ruleFromDraft", () => {
  it("keeps only the limits that are set, and reads grouped digits", () => {
    expect(
      ruleFromDraft(
        draft(
          { autoCompact: tokens("300,000"), provider: { mode: "off", tokens: "" } },
          { threadType: "owner" },
        ),
        [],
      ),
    ).toEqual({
      rule: { match: { threadType: "owner" }, limits: { autoCompact: 300_000, provider: "off" } },
    });
  });

  it("says why a rule cannot be saved", () => {
    expect(ruleFromDraft(draft({}), [])).toEqual({ problem: "empty" });
    expect(ruleFromDraft(draft({ reminder: tokens("soon") }), [])).toEqual({
      problem: "tokens",
      limit: "reminder",
    });
    // The reminder compacts nothing, so only the other two have a floor.
    expect(ruleFromDraft(draft({ reminder: tokens("90000") }), [])).toHaveProperty("rule");
    expect(ruleFromDraft(draft({ provider: tokens("150000") }), [])).toEqual({
      problem: "minimum",
      limit: "provider",
    });
    expect(
      ruleFromDraft(
        draft({ provider: tokens("400000") }, { threadType: "coordinator" }),
        DEFAULT_COMPACTION_RULES,
      ),
    ).toEqual({ problem: "duplicate" });
  });
});

describe("ruleCompactsDuringTurn", () => {
  const codexWork = ProviderInstanceId.make("codex_work");
  const providers = [
    { instanceId: codexWork, driver: ProviderDriverKind.make("codex"), models: [] },
  ];
  const warns = (rule: CompactionRule) =>
    ruleCompactsDuringTurn(rule, [...DEFAULT_COMPACTION_RULES, rule], providers);

  it("warns when a rule's provider limit fires before auto-compact, its own or another rule's", () => {
    expect(warns({ match: {}, limits: { autoCompact: 300_000, provider: 300_000 } })).toBe(true);
    expect(warns({ match: {}, limits: { autoCompact: 300_000, provider: 300_001 } })).toBe(false);
    // Coordinators already auto-compact at 300k, which this would now pre-empt.
    const onWork = { providerInstanceId: codexWork, threadType: "coordinator" } as const;
    expect(warns({ match: onWork, limits: { provider: 250_000 } })).toBe(true);
    expect(warns({ match: onWork, limits: { reminder: 250_000 } })).toBe(false);
    expect(warns({ match: { threadType: "regular" }, limits: { provider: 250_000 } })).toBe(false);
  });
});
