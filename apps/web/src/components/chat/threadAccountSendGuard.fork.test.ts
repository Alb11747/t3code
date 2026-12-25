import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import type { ThreadAccountPreview } from "@t3tools/contracts/threadAccount.fork";
import { expect, it } from "vite-plus/test";

import { accountSwitchCostNote } from "./threadAccountSendGuard.fork";

const WORK = RouterAccountAlias.make("account-0000000000000001");
const accounts = [
  {
    id: "work",
    driver: ProviderDriverKind.make("claudeAgent"),
    routerAlias: WORK,
    email: "work@example.com",
    usageLimits: { checkedAt: "2026-12-22T11:00:00.000Z", windows: [] },
  },
];
const preview = (current: RouterAccountAlias | null): ThreadAccountPreview => ({
  account: WORK,
  current,
  basis: current === null ? "placed" : "warm",
  approximate: false,
  switchBelowContextTokens: null,
});

// Moving 32 warm threads on 2026-12-20 to 22 wrote 6 million cached tokens again, while the same
// note stood under every switch, warm or not.
it("warns about a rewrite only while the thread's cache is warm", () => {
  const note = (
    value: ThreadAccountPreview | undefined,
    {
      context = "512k",
      owner = null,
    }: { context?: string | null; owner?: typeof WORK | null } = {},
  ) => accountSwitchCostNote({ accounts, preview: value, owner, context });
  expect(note(preview(WORK))).toContain("512k context is cached on work");
  expect(note(preview(WORK))).toContain("writes all of it again");
  expect(note(preview(null))).toContain("No account has the thread's 512k context cached");
  // An unread preview or a bound conversation cannot vouch for either.
  for (const unknown of [note(undefined), note(null), note(preview(null), { owner: WORK })]) {
    expect(unknown).toBe("Switching re-sends the thread's 512k context as a cold cache write.");
  }
  expect(note(preview(null), { context: null })).toBe(
    "Switching re-sends the thread's context as a cold cache write.",
  );
});
