import { expect, it } from "@effect/vitest";

import { codexThreadFunding, planUsageOnlyPatch } from "./codexThreadFunding.fork.ts";

// rules.md#codex-credit-limits
it.each([
  [{}, "inherit", "default"],
  [{ planUsageOnly: false }, "inherit", "default"],
  [{ planUsageOnly: true }, "plan-only", "until-reset"],
  [{ planUsageOnly: true, codexQuotaWait: "return-error" }, "plan-only", "return-error"],
  [{ planUsageOnly: true, codexFunding: "plan-only" }, "plan-only", "default"],
  [{ planUsageOnly: true, codexFunding: "inherit" }, "inherit", "default"],
  [{ planUsageOnly: true, codexFunding: "allow-credits" }, "allow-credits", "default"],
  [{ planUsageOnly: false, codexFunding: "plan-only" }, "plan-only", "default"],
] as const)("reads %o as %s and %s", (saved, funding, wait) => {
  expect(codexThreadFunding(saved)).toEqual({ funding, wait });
});

it("keeps a saved plan-only through the old flag except when Codex itself turns it off", () => {
  const saved = { codexFunding: "plan-only", codexQuotaWait: "default" } as const;
  const after = (flag: boolean, codex: boolean) => {
    const { codexFunding, codexQuotaWait } = {
      ...saved,
      ...planUsageOnlyPatch(saved, flag, codex),
    };
    return [codexFunding, codexQuotaWait];
  };
  expect(after(true, false)).toEqual(["plan-only", "default"]);
  expect(after(false, false)).toEqual(["plan-only", "default"]);
  expect(after(true, true)).toEqual(["plan-only", "default"]);
  expect(after(false, true)).toEqual(["inherit", "default"]);
});
