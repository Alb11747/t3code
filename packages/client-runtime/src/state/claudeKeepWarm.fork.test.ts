import type { DelegateStartHold } from "@t3tools/contracts/orchestrationV2";
import { EventId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { routerReasonText } from "@t3tools/contracts/claudeKeepWarm.fork";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { describe, expect, it } from "vite-plus/test";

import {
  accountChangeWaitCopy,
  compactAndSwitchInput,
  heldRunIsCompaction,
  keepWarmHoldActions,
  keepWarmHoldCopy,
  parkedClaudeRun,
  parkedClaudeRunBlocksSend,
  parkedClaudeRunCopy,
  queuedRunStatusLine,
  startWaitLabel,
  threadWait,
  stalledRollupLabel,
  stalledRollupStatus,
  stalledSubagentsByThread,
  subagentRowWaitLabel,
  subagentWaitDetail,
  subagentWaitStatusLabel,
  subagentWaitsByThread,
  waitLabel,
} from "./claudeKeepWarm.fork.ts";
import { presentPendingBackgroundWork } from "./threadExecution.ts";
import { reportingThreadNoticePresentation } from "../work-log/presentation.ts";

describe("stalledSubagentsByThread", () => {
  it("rolls held subagents up to their parent, leaving out idle children and side chats", () => {
    const rootId = ThreadId.make("root");
    const shell = (
      id: string,
      overrides: Partial<Parameters<typeof stalledSubagentsByThread>[0][number]> = {},
    ) => ({
      id: ThreadId.make(id),
      lineage: {
        rootThreadId: rootId,
        parentThreadId: rootId,
        relationshipToParent: "subagent" as const,
      },
      keepWarmStalled: true,
      ...overrides,
    });
    const result = stalledSubagentsByThread([
      shell("root", {
        lineage: { rootThreadId: rootId, parentThreadId: null, relationshipToParent: null },
      }),
      shell("stalled-child"),
      shell("codex-child", {
        keepWarmStalled: false,
        codexUsageHold: { token: EventId.make("codex-hold"), reason: "usage-limit", resetAt: null },
      }),
      shell("idle-child", { keepWarmStalled: false }),
      shell("side-chat", {
        lineage: {
          rootThreadId: rootId,
          parentThreadId: rootId,
          relationshipToParent: "fork",
          sideChat: true,
        },
      }),
    ]);
    expect(result.get(rootId)).toEqual([
      ThreadId.make("stalled-child"),
      ThreadId.make("codex-child"),
    ]);
  });
});

describe("subagentWaitsByThread", () => {
  it("shows a native subagent's wait, which only its parent's hold names", () => {
    const rootId = ThreadId.make("root");
    const nativeId = ThreadId.make("native");
    const threads = [
      {
        id: rootId,
        lineage: { rootThreadId: rootId, parentThreadId: null, relationshipToParent: null },
        keepWarmStalled: true,
        keepWarmHold: {
          kind: "pin" as const,
          routerReason: "short_cap",
          releaseAt: "2026-12-22T14:00:00.000Z",
          resetAt: "2026-12-22T15:00:00.000Z",
          subagentThreadId: nativeId,
        },
      },
    ];
    expect(stalledSubagentsByThread(threads).get(rootId)).toEqual([nativeId]);
    expect(subagentWaitDetail(subagentWaitsByThread(threads).get(nativeId))).toBe(
      "Held · short-session cap",
    );
    const waits = subagentWaitsByThread(threads);
    const row = { childThreadId: nativeId, status: "running" as const };
    expect(subagentRowWaitLabel(row, waits)).toBe("Held");
    expect(subagentRowWaitLabel({ ...row, status: "completed" }, waits)).toBeNull();
    // The hold names one subagent, so its siblings keep their run status.
    expect(
      subagentRowWaitLabel({ ...row, childThreadId: ThreadId.make("sibling") }, waits),
    ).toBeNull();
    const ended = threads.map((thread) => ({ ...thread, keepWarmStalled: false }));
    expect(stalledSubagentsByThread(ended).size).toBe(0);
    expect(subagentWaitsByThread(ended).size).toBe(0);
  });

  // Child rows used to show "Stalled or held" because they knew only the held subagent's id.
  it("names each held subagent by its own router kind, and parents by the kind below", () => {
    const rootId = ThreadId.make("root");
    const times = { releaseAt: "2026-12-10T12:00:00.000Z", resetAt: "2026-12-10T15:00:00.000Z" };
    const under = (parent: string) => ({
      rootThreadId: rootId,
      parentThreadId: ThreadId.make(parent),
      relationshipToParent: "subagent" as const,
    });
    const threads = [
      {
        id: rootId,
        lineage: { rootThreadId: rootId, parentThreadId: null, relationshipToParent: null },
      },
      {
        id: ThreadId.make("warm"),
        lineage: under("root"),
        keepWarmStalled: true,
        keepWarmHold: { ...times, routerReason: "protected_reserve" },
      },
      { id: ThreadId.make("middle"), lineage: under("root") },
      {
        id: ThreadId.make("pinned"),
        lineage: under("middle"),
        keepWarmStalled: true,
        keepWarmHold: { ...times, kind: "pin" as const, routerReason: "short_cap" },
      },
    ];
    const waits = subagentWaitsByThread(threads);
    const warm = waits.get(ThreadId.make("warm"));
    const middle = waits.get(ThreadId.make("middle"));
    const pinned = waits.get(ThreadId.make("pinned"));

    expect(subagentWaitStatusLabel(warm)).toBe("Stalled");
    expect(subagentWaitDetail(warm)).toBe("Stalled · usage reserve");
    expect(subagentWaitStatusLabel(pinned)).toBe("Held");
    expect(subagentWaitDetail(pinned)).toBe("Held · short-session cap");
    expect(subagentWaitStatusLabel(middle)).toBe("Subagent waiting");
    expect(subagentWaitDetail(middle)).toBe("Waiting on a subagent · Held · short-session cap");
    // Same set as the id rollup, so every listed row finds its entry.
    const ids = stalledSubagentsByThread(threads).get(rootId) ?? [];
    expect(ids.every((id) => waits.has(id))).toBe(true);
    expect(stalledRollupLabel(ids.map((id) => waits.get(id)))).toBe("1 stalled · 1 held");
    expect(stalledRollupStatus(ids.map((id) => waits.get(id)))).toBe("1 Stalled · 1 Held");
    expect(stalledRollupLabel([undefined])).toBe("1 stalled or held");
    // A released hold stays listed until its reset and keeps the router's kind.
    const released = subagentWaitsByThread([
      ...threads.slice(0, 3),
      { ...threads[3]!, keepWarmHold: { ...threads[3]!.keepWarmHold!, released: true } },
    ]);
    expect(subagentWaitStatusLabel(released.get(ThreadId.make("pinned")))).toBe("Held");

    const task = (childId: string, description: string) => ({
      taskId: `task-${childId}`,
      kind: "subagent" as const,
      description,
      childThreadId: ThreadId.make(childId),
    });
    expect(
      presentPendingBackgroundWork([task("warm", "Review")], undefined, ids, waits)?.title,
    ).toBe("Stalled · Review");
    expect(
      presentPendingBackgroundWork([task("middle", "Check")], undefined, ids, waits)?.title,
    ).toBe("Subagent waiting · Check");
    expect(
      presentPendingBackgroundWork(
        [task("warm", "Build"), task("middle", "Check")],
        undefined,
        ids,
        waits,
      )?.title,
    ).toBe("Waiting on 2 subagents · 1 stalled · 1 held");
  });

  // Its parent showed a running timer for a subagent T3 had not launched yet.
  it("says a subagent waits to launch, never Held, while T3 has not started it", () => {
    const rootId = ThreadId.make("root");
    const child = ThreadId.make("child");
    const waits = subagentWaitsByThread([
      {
        id: child,
        lineage: {
          rootThreadId: rootId,
          parentThreadId: rootId,
          relationshipToParent: "subagent",
        },
        startHeld: { reason: "usage_limit", until: "2026-12-10T15:00:00.000Z" },
      },
    ]);
    const wait = waits.get(child);
    expect(subagentWaitStatusLabel(wait)).toBe("Waiting to launch");
    expect(subagentWaitDetail(wait)).toBe("Waiting to launch · usage limit reached");
    expect(stalledRollupLabel([wait])).toBe("1 waiting to launch");
  });
});

describe("startWaitLabel", () => {
  // Both mobile apps said only "Waiting" for a delegated run T3 had not launched.
  it("names the wait in a list row, and adds the reason and start for an open thread", () => {
    const until = "2026-12-10T15:00:00.000Z";
    const open = (reason: DelegateStartHold["reason"], at: string | null) =>
      startWaitLabel({ startHeld: { reason, until: at } }, undefined, () => "3:00 PM");
    expect(startWaitLabel({ startHeld: { reason: "usage_limit", until } })).toBe(
      "Waiting to launch",
    );
    expect(open("usage_limit", until)).toBe("Waiting to launch · usage limit until 3:00 PM");
    expect(open("usage_limit", null)).toBe("Waiting to launch · usage limit reached");
    expect(open("provider_busy", null)).toBe("Waiting to launch · provider is busy");
    expect(open("checkout_busy", null)).toBe("Waiting to launch · worktree in use");
    expect(open("start_slots", null)).toBe("Waiting to launch · other agents starting first");
    expect(startWaitLabel({})).toBeNull();
  });

  it("keeps a Codex hold's own wording", () => {
    const codexUsageHold = {
      token: EventId.make("codex-hold"),
      reason: "usage-limit" as const,
      resetAt: null,
    };
    expect(startWaitLabel({ codexUsageHold })).toBe("Waiting for Codex quota");
    expect(startWaitLabel({ codexUsageHold: { ...codexUsageHold, reason: "paused" } })).toBe(
      "Codex is paused",
    );
  });
});

const NOW = Date.parse("2026-11-27T10:00:00.000Z");
const HELD = "held@example.com";
const account = (email: string, alias: string, usedPercent: number) => ({
  id: email,
  driver: ProviderDriverKind.make("claudeAgent"),
  routerAlias: RouterAccountAlias.make(alias),
  email,
  usageLimits: {
    checkedAt: "2026-11-27T09:59:00.000Z",
    windows: [{ id: "five_hour", kind: "session" as const, label: "5h", usedPercent }],
  },
});
const accountState = (spareUsed: number | null) => ({
  sourceId: UsageLimitSourceId.make("hub"),
  instanceId: ProviderInstanceId.make("claude"),
  accounts: [
    account(HELD, "account-0000000000000001", 100),
    ...(spareUsed === null
      ? []
      : [account("spare@example.com", "account-0000000000000002", spareUsed)]),
  ],
  next: null,
  owner: null,
});
const pinHold = {
  kind: "pin" as const,
  waitingForAccount: true as const,
  account: HELD,
  resetAt: "2026-11-27T12:00:00.000Z",
  releaseAt: "2026-11-27T10:05:00.000Z",
};
const actionsFor = (
  hold: Parameters<typeof keepWarmHoldActions>[0]["hold"],
  accounts: Parameters<typeof keepWarmHoldActions>[0]["accounts"] = accountState(20),
) => keepWarmHoldActions({ hold, accounts, model: "claude-sonnet-5-5", now: NOW });

describe("keepWarmHoldActions", () => {
  it("offers fallback, not Run now, for a waiting pin whose account is out on every router", () => {
    for (const usageHoldOverride of [undefined, true] as const) {
      const actions = actionsFor({
        ...pinHold,
        ...(usageHoldOverride ? { usageHoldOverride } : {}),
      });
      expect(actions.runNow).toBeNull();
      expect(actions.allowFallback).toBe(true);
      expect(actions.switchAccount).toBe(true);
    }
  });

  it("keeps Run now for reserve and short-cap holds on an override router", () => {
    for (const extra of [
      { protectedReserve: true as const },
      { reason: "short_cap" as const },
      { routerReason: "worker_cap" },
    ]) {
      expect(actionsFor({ ...pinHold, usageHoldOverride: true, ...extra }).runNow).toEqual({
        kind: "override",
        untilReset: true,
      });
    }
    // Neither a reserve nor a cap is cured by fallback.
    expect(actionsFor({ ...pinHold, protectedReserve: true }).allowFallback).toBe(false);
    expect(actionsFor({ ...pinHold, reason: "short_cap" }).allowFallback).toBe(false);
    expect(actionsFor({ ...pinHold, routerReason: "worker_cap" }).allowFallback).toBe(false);
    // Once the account has nothing left, it is.
    expect(
      actionsFor({ ...pinHold, routerReason: "worker_cap", accountSpent: true }).allowFallback,
    ).toBe(true);
  });

  // With the reset more than priority_move_after_s away, the router moves a released warm thread
  // off a used-up account at once and rewrites its cache (its
  // TestCoordinatorMoves_OverrideMovesAtProviderExhaustion, 2026-12-22).
  it("offers a switch, not Run now, for a stall or hold on an account at its limit", () => {
    const warm = {
      account: HELD,
      usageHoldOverride: true as const,
      resetAt: pinHold.resetAt,
      releaseAt: pinHold.releaseAt,
    };
    expect(actionsFor({ ...warm, accountSpent: true })).toMatchObject({
      runNow: null,
      switchAccount: true,
      compact: false,
    });
    expect(actionsFor(warm).runNow).toEqual({ kind: "override", untilReset: true });
    const cold = { ...warm, kind: "pin" as const, protectedReserve: true as const };
    expect(actionsFor({ ...cold, accountSpent: true })).toMatchObject({
      runNow: null,
      switchAccount: true,
      pause: true,
    });
    expect(actionsFor(cold).runNow).toEqual({ kind: "override", untilReset: true });
  });

  it("lets a running Run now change, except on a router without overrides or at the limit", () => {
    const { kind: _kind, waitingForAccount: _waiting, ...warm } = pinHold;
    const running = { ...warm, usageHoldOverride: true as const, released: true };
    expect(actionsFor(running).changeRunNow).toBe(true);
    const waiting = { ...running, released: false, activeRelease: true as const };
    expect(actionsFor(waiting).changeRunNow).toBe(true);
    expect(actionsFor({ ...waiting, accountSpent: true }).changeRunNow).toBe(false);
    expect(actionsFor({ ...warm, released: true }).changeRunNow).toBe(false);
    expect(actionsFor({ ...warm, usageHoldOverride: true }).changeRunNow).toBe(false);
  });

  it("runs a warm stall until its reset on an older router, and only with a reset ahead", () => {
    const warm = { resetAt: pinHold.resetAt, releaseAt: pinHold.releaseAt };
    expect(actionsFor(warm).runNow).toEqual({ kind: "until_reset" });
    expect(actionsFor({ ...warm, resetAt: "2026-11-27T09:00:00.000Z" }).runNow).toBeNull();
    expect(actionsFor({ ...warm, usageHoldOverride: true }).runNow).toEqual({
      kind: "override",
      untilReset: true,
    });
  });

  // The router's own switch waits for a new user prompt, so it never moved a turn that stalled
  // between tool calls and then blamed the other accounts (2026-12-18).
  it("lets the user pick another account for a warm stall, even one with no known room", () => {
    const warm = { account: HELD, resetAt: pinHold.resetAt, releaseAt: pinHold.releaseAt };
    expect(actionsFor(warm).switchAccount).toBe(true);
    expect(actionsFor(warm, accountState(100)).switchAccount).toBe(true);
    expect(actionsFor(warm, accountState(null)).switchAccount).toBe(false);
    expect(actionsFor(warm, null).switchAccount).toBe(false);
  });

  it("leaves a way out when a pin hold has nothing else to offer", () => {
    const stuck = actionsFor({ ...pinHold, resetUnknown: true }, accountState(null));
    expect(stuck).toMatchObject({
      runNow: null,
      switchAccount: false,
      allowFallback: false,
      pause: false,
      snooze: false,
      stopTurn: true,
    });
    expect(actionsFor(pinHold).stopTurn).toBe(false);
    // A stall with no known reset cannot pause either; the server would refuse it.
    const { kind: _kind, ...stall } = pinHold;
    expect(actionsFor({ ...stall, resetUnknown: true }).pause).toBe(false);
    expect(
      keepWarmHoldCopy({ ...stall, resetUnknown: true }, (iso) => `<${iso}>`).description,
    ).toContain(`The router knows no reset and checks again <${pinHold.releaseAt}>`);
    // Still loading: the hub may yet list another account.
    const loading = { hold: { ...pinHold, resetUnknown: true }, model: null, now: NOW };
    expect(keepWarmHoldActions({ ...loading, accounts: undefined }).stopTurn).toBe(false);
    expect(actionsFor({ ...pinHold, resetUnknown: true }, null).stopTurn).toBe(true);
  });

  it("carries only the active provider’s effective wait into compact and switch", () => {
    const { sourceId, instanceId, accounts } = accountState(20);
    const id = ThreadId.make("thread");
    const modelSelection = { instanceId, model: "claude-opus-5-5" };
    const account = accounts[1]!.routerAlias;
    const choice = { sourceId, instanceId, account: accounts[0]!.routerAlias, stall: true };
    const paused = { ...choice, stall: false, stallResumesAt: pinHold.resetAt };
    for (const [accountChoice, now, stall] of [
      [choice, NOW, true],
      [{ ...choice, stall: false }, NOW, false],
      [null, NOW, false],
      [paused, NOW, false],
      [paused, Date.parse(pinHold.resetAt), true],
      [{ ...choice, instanceId: ProviderInstanceId.make("other") }, NOW, false],
    ] as const) {
      expect(compactAndSwitchInput({ id, modelSelection, accountChoice }, account, now)).toEqual({
        threadId: id,
        account,
        stall,
        compactFirst: true,
        requireCompaction: true,
      });
    }
  });

  it("offers compact and switch for a large warm stall, to every other account", () => {
    const warm = { account: HELD, resetAt: pinHold.resetAt, releaseAt: pinHold.releaseAt };
    const hub = { ...accountState(100), compactsHeld: true };
    const offered = (
      hold: Parameters<typeof keepWarmHoldActions>[0]["hold"],
      accounts: Parameters<typeof keepWarmHoldActions>[0]["accounts"],
      contextTokens: number | null,
    ) =>
      keepWarmHoldActions({
        hold,
        accounts,
        model: "claude-opus-5-5",
        now: NOW,
        contextTokens,
      }).compactAndSwitch.map((entry) => entry.email);
    // Every other account, as the picker lists them; never the held one.
    expect(offered(warm, hub, 150_000)).toEqual(["spare@example.com"]);
    expect(offered(warm, hub, 40_000)).toEqual([]);
    expect(offered(warm, hub, null)).toEqual([]);
    // An older host would switch a held turn at once.
    expect(offered(warm, accountState(100), 150_000)).toEqual([]);
    // The router sends a warm stall's compaction past its reserve and cap (rule cache-keeping).
    for (const line of [
      { protectedReserve: true as const },
      { reason: "short_cap" as const },
      { routerReason: "worker_cap" },
    ]) {
      expect(offered({ ...warm, ...line }, hub, 150_000)).toEqual(["spare@example.com"]);
      expect(actionsFor({ ...warm, ...line }, hub).compact).toBe(true);
    }
    // A pin's compaction would wait too, and nothing runs on an account at its own limit.
    expect(offered(pinHold, hub, 150_000)).toEqual([]);
    expect(actionsFor(pinHold, hub).compact).toBe(false);
    expect(offered({ ...warm, accountSpent: true }, hub, 150_000)).toEqual([]);
    // A held compaction, such as an earlier move's, is never stopped for another.
    expect(
      keepWarmHoldActions({
        hold: warm,
        accounts: hub,
        model: "claude-opus-5-5",
        now: NOW,
        contextTokens: 150_000,
        heldCompaction: true,
      }).compactAndSwitch,
    ).toEqual([]);
  });

  it("tells a held compaction from a held turn", () => {
    const projection = {
      runs: [
        { id: RunId.make("run-compact"), userMessageId: "message-compact" },
        { id: RunId.make("run-work"), userMessageId: "message-work" },
      ],
      messages: [
        { id: "message-compact", role: "user", text: "/compact", attachments: [] },
        { id: "message-work", role: "user", text: "Fix the parser", attachments: [] },
      ],
    };
    expect(heldRunIsCompaction(projection, RunId.make("run-compact"))).toBe(true);
    expect(heldRunIsCompaction(projection, RunId.make("run-work"))).toBe(false);
    expect(heldRunIsCompaction(projection, null)).toBe(false);
  });
});

describe("threadWait", () => {
  // Router rule stall-or-hold: the thread's label is the router's kind for its own hold.
  it("names a thread's own wait by the router's kind", () => {
    const hold = { releaseAt: "2026-12-10T12:00:00.000Z", resetAt: "2026-12-10T15:00:00.000Z" };
    expect(threadWait({ keepWarmStalled: true, keepWarmHold: hold })?.kind).toBe("stalled");
    expect(
      threadWait({ keepWarmStalled: true, keepWarmHold: { ...hold, kind: "pin" } })?.kind,
    ).toBe("held");
    expect(threadWait({ keepWarmStalled: false, keepWarmHold: null })).toBeNull();
    // A server that predates `keepWarmHold` sends only the flag; clients store its absence as null.
    expect(threadWait({ keepWarmStalled: true, keepWarmHold: null })?.kind).toBe("stalled");
    expect(threadWait({ keepWarmStalled: true })).toEqual({
      kind: "stalled",
      reason: null,
    });
  });

  // A released hold keeps `keepWarmStalled` until its reset, so the row still shows a wait; it
  // read "Subagent waiting" with no subagent below it until threadWait kept the router's kind.
  it("names a released hold by the router's kind while the thread still shows it", () => {
    const hold = {
      releaseAt: "2026-12-10T12:00:00.000Z",
      resetAt: "2026-12-10T15:00:00.000Z",
      released: true,
    };
    expect(threadWait({ keepWarmStalled: true, keepWarmHold: hold })?.kind).toBe("stalled");
    expect(
      threadWait({ keepWarmStalled: true, keepWarmHold: { ...hold, kind: "pin" } })?.kind,
    ).toBe("held");
    expect(threadWait({ keepWarmStalled: false, keepWarmHold: hold })).toBeNull();
  });
});

describe("waitLabel", () => {
  // Reasons the router sent T3 in the week to 2026-12-22. About one wait in 25 showed as "capped",
  // "keep alive room" or "dispatch limit".
  it("puts every reason the router sends in words, the same for users and agents", () => {
    for (const reason of [
      "worker_cap",
      "protected_reserve",
      "dispatch_limit",
      "no_room",
      "reserve",
      "keep_alive_room",
      "capped",
      "quota_margin",
      "short_cap",
      "near_reset",
      "proxy_excluded",
    ]) {
      const text = routerReasonText(reason);
      expect(text).not.toBe(reason.replaceAll("_", " "));
      expect(waitLabel({ kind: "stalled", reason })).toBe(`Stalled · ${text}`);
    }
    expect(waitLabel({ kind: "held", reason: "no_room" })).toBe("Held · waiting for room");
    expect(waitLabel({ kind: "held", reason: "new_rule" })).toBe("Held · new rule");
  });
});

describe("keepWarmHoldCopy", () => {
  it("describes a waiting pin with the client's time format", () => {
    expect(keepWarmHoldCopy(pinHold, (iso) => `<${iso.slice(11, 16)}>`)).toEqual({
      title: "Held",
      description: `This thread is set to wait for ${HELD}, which resets <12:00>.`,
    });
  });

  // Router rule stall-or-hold: the router's kind names the wait, never a reason flag.
  it("calls a warm reserve wait stalled and a pin's held, with the router's reason", () => {
    const {
      kind: _kind,
      waitingForAccount: _waiting,
      ...warm
    } = {
      ...pinHold,
      protectedReserve: true as const,
    };
    expect(keepWarmHoldCopy(warm, (iso) => iso).title).toBe("Stalled · usage reserve");
    expect(keepWarmHoldCopy({ ...warm, kind: "pin" }, (iso) => iso).title).toBe(
      "Held · usage reserve",
    );
    expect(
      keepWarmHoldCopy({ ...warm, kind: "pin", routerReason: "new_rule" }, (iso) => iso).title,
    ).toBe("Held · new rule");
  });

  it("says the usage limit is reached, warm or cold, once the account has nothing left", () => {
    const spent = {
      ...pinHold,
      accountSpent: true as const,
      routerReason: "worker_cap",
      usedPercent: 100,
      limitPercent: 40,
    };
    expect(keepWarmHoldCopy(spent, () => "<time>")).toEqual({
      title: "Usage limit reached",
      description: `${HELD}'s limit resets <time>.`,
    });
    const expires = "2026-12-24T17:25:00Z";
    const copy = keepWarmHoldCopy({ ...spent, cache: "warm", cacheExpiresAt: expires }, (iso) =>
      iso === expires ? "17:25" : "<reset>",
    );
    expect(copy.description).toContain("17:25");
    expect(copy.description).toContain("Switching accounts");
    expect(copy.description).toContain("<reset>");
    const { kind: _kind, ...warm } = spent;
    expect(keepWarmHoldCopy({ ...warm, window: "7d" }, () => "<time>")).toEqual({
      title: "Usage limit reached",
      description: `${HELD}'s weekly limit resets <time>.`,
    });
    expect(keepWarmHoldCopy({ ...warm, released: true }, () => "<time>").title).toBe(
      "Run now is on",
    );
  });

  // Read as a limit on how many agents run at once until the numbers showed it is quota.
  it("says how much quota a worker reserve keeps, and when a Run now ceiling is in the way", () => {
    const { waitingForAccount: _waiting, ...hold } = {
      ...pinHold,
      routerReason: "worker_cap",
      usedPercent: 78,
      limitPercent: 40,
    };
    const copy = keepWarmHoldCopy(hold, () => "<time>");
    expect(copy.title).toBe("Held · worker usage reserve");
    expect(copy.description).toMatch(
      /^22% of the 5-hour limit is left\. The router keeps the last 60% from agent-started work\. /,
    );
    const capped = { ...hold, activeRelease: true as const, maxUsedPercent: 60 };
    expect(keepWarmHoldCopy(capped, () => "<time>").description).toMatch(
      /^Run now applies only up to 60% used\. 22% of the 5-hour limit is left\. /,
    );
  });
});

it("says how long Run now stays on, and that it is on while the turn still waits", () => {
  const hold = { releaseAt: "2026-12-10T12:00:00.000Z", resetAt: "2026-12-10T15:00:00.000Z" };
  const released = { ...hold, released: true };
  expect(keepWarmHoldCopy(released, () => "3:00 PM")).toEqual({
    title: "Run now is on",
    description: "Until 3:00 PM.",
  });
  expect(
    keepWarmHoldCopy(
      { ...released, permanent: true, maxUsedPercent: 95, scope: "overall", tier: "priority" },
      () => "3:00 PM",
    ).description,
  ).toBe(
    "Until you turn it off. Up to 95% used across Claude accounts. Priority threads go first.",
  );
  expect(keepWarmHoldCopy({ ...hold, activeRelease: true }, () => "3:00 PM").description).toMatch(
    /^Run now is on, but the router still cannot send this turn\./,
  );
});

describe("background work an account change waits for", () => {
  // Mobile said nothing after the change, and showed no status on the queued message.
  it("names the work after the change and on the queued message", () => {
    expect(accountChangeWaitCopy({ waitsForBackgroundWork: ["Build", "Watch CI"] })).toEqual({
      title: "The account changes when background work ends",
      description:
        "The new account needs a new Claude process. New messages wait, because starting it now would stop: Build, Watch CI",
    });
    expect(accountChangeWaitCopy("pin-may-linger")).toBeNull();
    expect(accountChangeWaitCopy(undefined)).toBeNull();

    const status = "queued" as const;
    const waiting = { delivery: "queued" as const, deliveryLabel: "Waiting for background work" };
    const waitsForBackgroundWork = {
      work: ["Build", "Watch CI"],
      afterRunId: RunId.make("run"),
    };
    expect(queuedRunStatusLine({ ...waiting, run: { status, waitsForBackgroundWork } })).toBe(
      "Waiting for background work · Build, Watch CI",
    );
    expect(
      queuedRunStatusLine({ delivery: "queued", deliveryLabel: "Queued", run: { status } }),
    ).toBeNull();
    expect(
      queuedRunStatusLine({ delivery: "pending", deliveryLabel: "Pending", run: { status } }),
    ).toBe("Pending");
  });
});

describe("a message Claude refused to protect background work", () => {
  const parked = {
    id: RunId.make("parked"),
    status: "queued" as const,
    waitsForBackgroundWork: {
      work: ["Watch CI"],
      afterRunId: RunId.make("prior"),
      reason: "claude_replacement" as const,
    },
  };
  const later = { id: RunId.make("later"), status: "queued" as const };

  it("lets only the parked message retry, and only while no turn runs", () => {
    const idle = { parkedClaudeRun: parkedClaudeRun([later, parked]), canSendNow: true };
    expect(parkedClaudeRunBlocksSend(idle, parked.id)).toBe(false);
    expect(parkedClaudeRunBlocksSend(idle, later.id)).toBe(true);
    // Its own wake runs ahead of it, and nothing may steer into that turn.
    expect(parkedClaudeRunBlocksSend({ ...idle, canSendNow: false }, parked.id)).toBe(true);
  });

  it("leaves paused queues, account moves and released messages to their own controls", () => {
    const { reason: _reason, ...accountMove } = parked.waitsForBackgroundWork;
    for (const run of [
      { ...parked, queueHeld: true },
      { ...parked, waitsForBackgroundWork: accountMove },
      later,
    ]) {
      const queue = { parkedClaudeRun: parkedClaudeRun([run]), canSendNow: true };
      expect(queue.parkedClaudeRun).toBeNull();
      expect(parkedClaudeRunBlocksSend(queue, later.id)).toBe(false);
    }
  });

  it("names the work once, and offers removal only for a message with a row", () => {
    expect(parkedClaudeRunCopy(parked, [{ run: parked }])).toMatch(
      /Watch CI.*retries automatically.*recurring job.*remove the waiting message/,
    );
    expect(parkedClaudeRunCopy(parked, [{ run: later }])).not.toMatch(/remove the waiting message/);
    const deliveryLabel = "Waiting for background work";
    expect(queuedRunStatusLine({ delivery: "queued", deliveryLabel, run: parked })).toBe(
      deliveryLabel,
    );
  });
});

describe("reportingThreadNoticePresentation", () => {
  it("names a reportTo wait notice by the router's kind and reason, not Updated", () => {
    const notice = {
      source: { kind: "reporting_thread" as const, childThreadId: ThreadId.make("child") },
      outcome: "updated" as const,
      summary: "Child is held",
    };
    expect(
      reportingThreadNoticePresentation(
        { ...notice, wait: "held", waitReason: "account_bound" },
        "Child",
      ),
    ).toMatchObject({ status: null, statusLabel: "Held · bound to its account" });
    expect(
      reportingThreadNoticePresentation({ ...notice, wait: "stalled" }, "Child")?.statusLabel,
    ).toBe("Stalled");
    expect(reportingThreadNoticePresentation(notice, "Child")?.statusLabel).toBe("Updated");
  });
});
