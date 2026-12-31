import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import type { ThreadAccountPreview } from "@t3tools/contracts/threadAccount.fork";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { describe, expect, it, vi } from "vite-plus/test";

import { accountShortLabel } from "@t3tools/shared/hubAccountLabel";
import {
  accountMoveNeedsConfirm,
  accountMovePolicy,
  accountRequestKind,
  createAccountSendGuard,
  sendJoinsRunningTurn,
} from "./threadAccountGuard.fork.ts";

const MAX = "account-1111111111111111" as RouterAccountAlias;
const PRO = "account-2222222222222222" as RouterAccountAlias;

const preview = (account: RouterAccountAlias, approximate = false): ThreadAccountPreview => ({
  account,
  current: MAX,
  basis: "placed",
  approximate,
  switchBelowContextTokens: null,
});

function setup() {
  let now = 0;
  let expire = () => {};
  let reads = 0;
  const guard = createAccountSendGuard({
    now: () => now,
    // The budget elapses only when the test says so.
    sleep: () => new Promise<void>((resolve) => (expire = resolve)),
  });
  const check = (
    shown: RouterAccountAlias | null | "current",
    fresh: ThreadAccountPreview | null,
  ) =>
    guard.check({
      threadKey: "t",
      kind: "next",
      shown,
      readFresh: async () => {
        reads += 1;
        return fresh;
      },
    });
  return {
    guard,
    check,
    advance: (ms: number) => (now += ms),
    expire: () => expire(),
    reads: () => reads,
  };
}

const choice = { sourceId: UsageLimitSourceId.make("hub"), account: MAX, stall: false };
const pausedChoice = { ...choice, stallResumesAt: "2026-12-31T12:00:00.000Z" };

// https://github.com/Alb11747/t3code/issues/241
it("keeps the resumed wait for immediate and compact-first moves", () => {
  const moves: Array<[RouterAccountAlias | null, boolean, boolean]> = [];
  const now = () => Date.parse(pausedChoice.stallResumesAt);
  const policy = accountMovePolicy(pausedChoice, true, now, (...args) => moves.push(args));
  expect(policy.waits).toBe(true);
  policy.move(PRO);
  policy.move(PRO, true);
  expect(moves).toEqual([
    [PRO, true, false],
    [PRO, true, true],
  ]);
});

it("rechecks a paused wait when a native confirmation stays open across reset", () => {
  const reset = Date.parse(pausedChoice.stallResumesAt);
  let time = reset - 1;
  const now = () => time;
  const set = vi.fn();
  const paused = accountMovePolicy(pausedChoice, false, now, set);
  const disabled = accountMovePolicy(choice, false, now, set);
  const absent = accountMovePolicy(null, false, now, set);
  const enabled = accountMovePolicy({ ...choice, stall: true }, false, now, set);
  expect(paused.waits).toBe(false);
  const confirm = () => paused.move(PRO, true);
  confirm();
  time = reset;
  confirm();
  paused.move(PRO);
  disabled.move(PRO, true);
  absent.move(PRO, true);
  enabled.move(PRO, true);
  expect(set.mock.calls).toEqual([
    [PRO, false, true],
    [PRO, true, true],
    [PRO, true, false],
    [PRO, false, true],
    [PRO, false, true],
    [PRO, true, true],
  ]);
});

describe("accountMoveNeedsConfirm", () => {
  it("asks before a large context leaves the account that has it cached", () => {
    const asks = (
      account: RouterAccountAlias,
      contextTokens: number | null = 60_000,
      data: ThreadAccountPreview = preview(MAX),
      isSuccess = true,
    ) => accountMoveNeedsConfirm({ account, contextTokens, preview: { data, isSuccess } });
    expect(asks(PRO)).toBe(true);
    // Back to the warm account, a small or unknown context, and a cold one cost nothing extra.
    expect(asks(MAX)).toBe(false);
    expect(asks(PRO, 59_999)).toBe(false);
    expect(asks(PRO, null)).toBe(false);
    expect(asks(PRO, 60_000, { ...preview(MAX)!, current: null })).toBe(false);
    // A timeout can resolve successfully with no preview.
    expect(asks(PRO, 60_000, null)).toBe(true);
    expect(asks(PRO, 60_000, null, false)).toBe(true);
    // A failed refresh keeps the last answer.
    expect(asks(MAX, 60_000, preview(MAX), false)).toBe(false);
  });
});

describe("createAccountSendGuard", () => {
  it("stops one send when the account changed; a press soon after sends whatever the router says", async () => {
    const { check, advance } = setup();
    expect(await check(MAX, preview(MAX))).toEqual({ send: true });
    expect(await check(MAX, preview(PRO))).toEqual({ send: false, from: MAX, to: PRO });
    // The router went back, or keeps alternating: the confirming press still sends.
    expect(await check(MAX, preview(MAX))).toEqual({ send: true });
    expect(await check(PRO, preview(MAX))).toEqual({ send: true });
    advance(30_000);
    expect(await check(PRO, preview(MAX))).toEqual({ send: false, from: PRO, to: MAX });
  });

  it("compares with the conversation's current account where no chip shows a pick", async () => {
    const { check } = setup();
    expect(await check("current", preview(MAX))).toEqual({ send: true });
    expect(await check("current", preview(PRO))).toEqual({ send: false, from: MAX, to: PRO });
  });

  it("sends without asking the router when the chip showed no account", async () => {
    const { check, reads } = setup();
    expect(await check(null, preview(PRO))).toEqual({ send: true });
    expect(reads()).toBe(0);
    expect(await check(MAX, null)).toEqual({ send: true });
    expect(await check(MAX, preview(PRO, true))).toEqual({ send: true });
  });

  it("never holds a send on a router that does not answer within the budget", async () => {
    const { guard, expire } = setup();
    const pending = guard.check({
      threadKey: "t",
      kind: "compaction",
      shown: MAX,
      readFresh: () => new Promise(() => {}),
    });
    expire();
    expect(await pending).toEqual({ send: true });
    const failed = guard.check({
      threadKey: "t",
      kind: "compaction",
      shown: MAX,
      readFresh: () => Promise.reject(new Error("hub down")),
    });
    expect(await failed).toEqual({ send: true });
  });

  it("does not treat the user's own account pick as a surprise for a while", async () => {
    const { guard, check, advance } = setup();
    guard.noteOwnChange("t");
    expect(await check(MAX, preview(PRO))).toEqual({ send: true });
    advance(30_000);
    expect(await check(MAX, preview(PRO))).toEqual({ send: false, from: MAX, to: PRO });
  });
});

describe("accountRequestKind", () => {
  it.each([
    ["/compact", false, "compaction"],
    [" /COMPACT keep the plan ", false, "compaction"],
    ["/compaction notes", false, "next"],
    ["fix the bug", true, "compaction"],
    ["fix the bug", false, "next"],
  ] as const)("%j (compacts first: %s) is %s", (text, compactsFirst, kind) => {
    expect(accountRequestKind({ text, compactsFirst })).toBe(kind);
  });
});

describe("accountShortLabel", () => {
  it("keeps the domain when two accounts share the name before it", () => {
    const account = (id: string, email: string) => ({
      id,
      email,
      routerAlias: MAX,
      plan: undefined,
    });
    const peers = [
      account("a", "alb@gmail.com"),
      account("b", "alb@hotmail.com"),
      account("c", "work@x.com"),
    ];
    expect(peers.map((peer) => accountShortLabel(peer, peers))).toEqual([
      "alb@gmail.com",
      "alb@hotmail.com",
      "work",
    ]);
  });
});

// Fork: Steer and Auto skipped the account check whenever a turn ran, though a send to
// another instance starts a new turn there, such as steering a running Astra turn back to Claude.
describe("sends that join the running turn", () => {
  const claude = ProviderInstanceId.make("claude_max");
  const claudeOther = ProviderInstanceId.make("claude_other");
  const astra = ProviderInstanceId.make("codex_personal");
  const runs = [
    { id: "run:1", providerInstanceId: claude },
    { id: "run:2", providerInstanceId: astra },
  ];
  const joins = (selectedInstanceId: ProviderInstanceId, steers = true, activeRunId = "run:2") =>
    sendJoinsRunningTurn({ steers, runs, activeRunId, selectedInstanceId });

  it("skips the check only for a steer on the running instance", () => {
    expect(joins(astra)).toBe(true);
    expect(joins(claude)).toBe(false);
    // An account sibling sharing the conversation still starts a new turn on that account.
    expect(joins(claudeOther, true, "run:1")).toBe(false);
    expect(joins(astra, false)).toBe(false);
    // A running run outside the loaded window cannot be compared, so the check runs.
    expect(joins(astra, true, "run:9")).toBe(false);
  });
});
