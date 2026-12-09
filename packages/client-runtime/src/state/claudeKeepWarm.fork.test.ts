import {
  EventId,
  ProviderDriverKind,
  ProviderInstanceId,
  RouterAccountAlias,
  RunId,
  ThreadId,
  UsageLimitSourceId,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  heldRunIsCompaction,
  keepWarmHoldActions,
  keepWarmHoldCopy,
  stalledSubagentsByThread,
} from "./claudeKeepWarm.fork.ts";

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
const accountState = (spareUsed: number | null, owner: string | null = null) => ({
  sourceId: UsageLimitSourceId.make("hub"),
  instanceId: ProviderInstanceId.make("claude"),
  accounts: [
    account(HELD, "account-0000000000000001", 100),
    ...(spareUsed === null
      ? []
      : [account("spare@example.com", "account-0000000000000002", spareUsed)]),
  ],
  next: null,
  steer: null,
  owner: owner === null ? null : RouterAccountAlias.make(owner),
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
      expect(actions.switchAccount).toBe("picker");
    }
  });

  it("keeps Run now for reserve and short-cap holds on an override router", () => {
    for (const extra of [{ protectedReserve: true as const }, { reason: "short_cap" as const }]) {
      expect(actionsFor({ ...pinHold, usageHoldOverride: true, ...extra }).runNow).toEqual({
        kind: "override",
        untilReset: true,
      });
    }
    // Neither a reserve nor a cap is cured by fallback.
    expect(actionsFor({ ...pinHold, protectedReserve: true }).allowFallback).toBe(false);
    expect(actionsFor({ ...pinHold, reason: "short_cap" }).allowFallback).toBe(false);
  });

  it("names a legacy warm release Run until reset, and only with a reset ahead", () => {
    const warm = { resetAt: pinHold.resetAt, releaseAt: pinHold.releaseAt };
    expect(actionsFor(warm).runNow).toEqual({ kind: "until_reset" });
    expect(actionsFor({ ...warm, resetAt: "2026-11-27T09:00:00.000Z" }).runNow).toBeNull();
    expect(actionsFor({ ...warm, usageHoldOverride: true }).runNow).toEqual({
      kind: "override",
      untilReset: true,
    });
  });

  it("shows a warm stall's switch only when another account can take the conversation", () => {
    const warm = { account: HELD, resetAt: pinHold.resetAt, releaseAt: pinHold.releaseAt };
    expect(actionsFor(warm).switchAccount).toBe("router");
    expect(actionsFor(warm, accountState(100)).switchAccount).toBeNull();
    expect(actionsFor(warm, accountState(null)).switchAccount).toBeNull();
    expect(actionsFor(warm, null).switchAccount).toBeNull();
    // A bound conversation needs the picker, which any other account can take.
    expect(actionsFor(warm, accountState(100, "account-0000000000000001")).switchAccount).toBe(
      "picker",
    );
  });

  it("leaves a way out when a pin hold has nothing else to offer", () => {
    const stuck = actionsFor({ ...pinHold, resetUnknown: true }, accountState(null));
    expect(stuck).toMatchObject({
      runNow: null,
      switchAccount: null,
      allowFallback: false,
      pause: false,
      snooze: false,
      stopTurn: true,
    });
    expect(actionsFor(pinHold).stopTurn).toBe(false);
    // Still loading: the hub may yet list another account.
    const loading = { hold: { ...pinHold, resetUnknown: true }, model: null, now: NOW };
    expect(keepWarmHoldActions({ ...loading, accounts: undefined }).stopTurn).toBe(false);
    expect(actionsFor({ ...pinHold, resetUnknown: true }, null).stopTurn).toBe(true);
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
    // A pin, reserve or cap hold's compaction would wait too.
    expect(offered(pinHold, hub, 150_000)).toEqual([]);
    expect(offered({ ...warm, protectedReserve: true }, hub, 150_000)).toEqual([]);
    expect(offered({ ...warm, reason: "short_cap" }, hub, 150_000)).toEqual([]);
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

describe("keepWarmHoldCopy", () => {
  it("describes a waiting pin with the client's time format", () => {
    expect(keepWarmHoldCopy(pinHold, (iso) => `<${iso.slice(11, 16)}>`)).toEqual({
      title: `Waiting for ${HELD}`,
      description: `This thread is set to wait for ${HELD}, which resets <12:00>.`,
    });
  });

  // Fork rule: a warm turn is stalled, never held; only a pin's reserve wait is held.
  it("calls a warm reserve wait stalled and a pin's held", () => {
    const {
      kind: _kind,
      waitingForAccount: _waiting,
      ...warm
    } = {
      ...pinHold,
      protectedReserve: true as const,
    };
    expect(keepWarmHoldCopy(warm, (iso) => iso).title).toBe("Stalled to keep cache warm");
    expect(keepWarmHoldCopy({ ...warm, kind: "pin" }, (iso) => iso).title).toBe(
      "Held by the router’s usage reserve",
    );
  });
});
