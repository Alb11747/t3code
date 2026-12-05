import {
  EventId,
  type OrchestrationV2ThreadShell,
  MessageId,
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
  pacedWaitAccount,
  pacedWaitRunId,
  stalledSubagentsByThread,
  threadPacedWait,
} from "./claudeKeepWarm.fork.ts";

const UNTIL = "2026-11-27T11:00:00.000Z";

describe("threadPacedWait", () => {
  it("is true only for queued work behind pacedUntil with no active run on wire shells", () => {
    const queued = {
      status: "queued" as const,
      activeRunId: null,
      activityRunStatus: null,
      pacedUntil: UNTIL,
    };
    expect(threadPacedWait(queued)).toBe(true);
    expect(threadPacedWait({ ...queued, pacedUntil: null })).toBe(false);
    expect(threadPacedWait({ ...queued, pacedUntil: undefined })).toBe(false);
    expect(threadPacedWait({ ...queued, status: "completed" })).toBe(false);
    // A running turn with a queued follow-up is working, not paced.
    expect(
      threadPacedWait({
        ...queued,
        activeRunId: RunId.make("run-1"),
        activityRunStatus: "running",
      }),
    ).toBe(false);
  });

  it("reads presented shells, including a runtime parked at idle by background work", () => {
    const queued = {
      pacedUntil: UNTIL,
      latestRun: { status: "queued" as const },
      runtime: { status: "queued" as const, activeRunId: null },
    };
    expect(threadPacedWait(queued)).toBe(true);
    expect(threadPacedWait({ ...queued, runtime: { status: "idle", activeRunId: null } })).toBe(
      true,
    );
    expect(
      threadPacedWait({
        ...queued,
        runtime: { status: "running", activeRunId: RunId.make("run-1") },
      }),
    ).toBe(false);
    expect(threadPacedWait({ ...queued, latestRun: { status: "completed" } })).toBe(false);
    expect(threadPacedWait({ ...queued, pacedUntil: null })).toBe(false);
  });
});

describe("stalledSubagentsByThread", () => {
  it("rolls held subagents up to their parent, leaving out idle children and side chats", () => {
    const rootId = ThreadId.make("root");
    const shell = (
      id: string,
      overrides: Partial<Parameters<typeof stalledSubagentsByThread>[0][number]> &
        Partial<Pick<OrchestrationV2ThreadShell, "status" | "pacedUntil" | "codexUsageHold">> = {},
    ) => ({
      id: ThreadId.make(id),
      lineage: {
        rootThreadId: rootId,
        parentThreadId: rootId,
        relationshipToParent: "subagent" as const,
      },
      keepWarmStalled: false,
      status: "queued" as const,
      activeRunId: null,
      activityRunStatus: null,
      pacedUntil: UNTIL,
      ...overrides,
    });
    const result = stalledSubagentsByThread([
      shell("root", {
        lineage: { rootThreadId: rootId, parentThreadId: null, relationshipToParent: null },
        pacedUntil: null,
        status: "running",
      }),
      shell("paced-child"),
      shell("codex-child", {
        status: "waiting",
        pacedUntil: null,
        codexUsageHold: { token: EventId.make("codex-hold"), reason: "usage-limit", resetAt: null },
      }),
      shell("cold-child", {
        keepWarmStalled: true,
        keepWarmHold: { cache: "cold", resetAt: UNTIL, releaseAt: UNTIL },
      }),
      shell("warm-child", {
        keepWarmHold: {
          kind: "pin",
          cache: "warm",
          refresh: "scheduled",
          resetAt: UNTIL,
          releaseAt: UNTIL,
        },
      }),
      shell("waiting-cache-child", {
        keepWarmHold: {
          kind: "pin",
          cache: "warm",
          refresh: "none",
          resetAt: UNTIL,
          releaseAt: UNTIL,
        },
      }),
      shell("idle-child", { status: "completed" }),
      shell("side-chat", {
        lineage: {
          rootThreadId: rootId,
          parentThreadId: rootId,
          relationshipToParent: "fork",
          sideChat: true,
        },
      }),
    ]);
    expect(result.get(rootId)).toEqual([ThreadId.make("warm-child")]);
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
  it("offers a move instead of Run now when a held account is out of quota", () => {
    const spent = {
      ...pinHold,
      cache: "warm",
      refresh: "none",
      accountSpent: true,
      usageHoldOverride: true,
    } as const;
    expect(actionsFor(spent).runNow).toBeNull();
    expect(actionsFor(spent).switchAccount).toBe("picker");
    expect(actionsFor(spent, accountState(100)).switchAccount).toBeNull();
  });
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

  it("keeps Run now for pace, reserve and short-cap holds on an override router", () => {
    for (const extra of [
      { paced: true as const },
      { protectedReserve: true as const },
      { reason: "short_cap" as const },
    ]) {
      expect(actionsFor({ ...pinHold, usageHoldOverride: true, ...extra }).runNow).toEqual({
        kind: "override",
        untilReset: true,
      });
    }
    // Neither a reserve nor a cap is cured by fallback; a paced waiting pin may still move.
    expect(actionsFor({ ...pinHold, protectedReserve: true }).allowFallback).toBe(false);
    expect(actionsFor({ ...pinHold, reason: "short_cap" }).allowFallback).toBe(false);
    expect(actionsFor({ ...pinHold, paced: true }).allowFallback).toBe(true);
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
  it("describes a warm cache without a refresh and switches to Held when it cools", () => {
    const warm = {
      ...pinHold,
      cache: "warm",
      refresh: "none",
      accountSpent: true,
      cacheExpiresAt: UNTIL,
    } as const;
    expect(keepWarmHoldCopy(warm, () => "<12:00>")).toEqual({
      title: `Waiting because ${HELD} is out of quota`,
      description: "The prompt cache expires <12:00>. The router checks again <12:00>.",
    });
    expect(keepWarmHoldCopy({ ...warm, cache: "cold" }, () => "<12:00>").title).toBe(
      `Held because ${HELD} is out of quota`,
    );
    expect(actionsFor({ ...warm, usageHoldOverride: true })).toMatchObject({
      runNow: null,
      pause: false,
      compact: false,
      snooze: false,
    });
  });

  it("describes a waiting pin with the client's time format", () => {
    expect(keepWarmHoldCopy(pinHold, (iso) => `<${iso.slice(11, 16)}>`)).toEqual({
      title: `Held waiting for ${HELD}`,
      description: `This thread is set to wait for ${HELD}, which resets <12:00>.`,
    });
  });
});

describe("paced waits", () => {
  it("starts the first user message in queue order, skipping reports the server refuses", () => {
    const run = (id: string, ordinal: number, extra: object = {}) => ({
      id: RunId.make(id),
      status: "queued" as const,
      ordinal,
      userMessageId: MessageId.make(`message-${id}`),
      ...extra,
    });
    const message = (id: string, extra: object = {}) => ({
      id: MessageId.make(`message-${id}`),
      ...extra,
    });
    const projection = {
      runs: [
        run("report", 0),
        run("held", 1, { queueHeld: true }),
        run("later", 3),
        run("moved-first", 4, { queuePosition: 2 }),
        { ...run("done", -1), status: "completed" as const },
      ],
      messages: [
        message("report", { delegatedCompletion: { taskId: "task-1" } }),
        message("held"),
        message("later"),
        message("moved-first"),
        message("done"),
      ],
    } as unknown as Parameters<typeof pacedWaitRunId>[0];
    expect(pacedWaitRunId(projection)).toBe(RunId.make("moved-first"));
    expect(
      pacedWaitRunId({ runs: [projection.runs[0]!], messages: projection.messages }),
    ).toBeNull();
  });

  it("names the chosen account, else the router's next pick", () => {
    const state = {
      ...accountState(20),
      next: RouterAccountAlias.make("account-0000000000000002"),
    };
    const modelSelection = { instanceId: ProviderInstanceId.make("claude"), model: "m" };
    expect(pacedWaitAccount({ modelSelection }, state)).toBe("spare@example.com");
    expect(
      pacedWaitAccount(
        {
          modelSelection,
          accountChoice: {
            sourceId: UsageLimitSourceId.make("hub"),
            account: RouterAccountAlias.make("account-0000000000000001"),
            stall: false,
          },
        },
        state,
      ),
    ).toBe(HELD);
    expect(pacedWaitAccount({ modelSelection }, undefined)).toBeNull();
  });
});
