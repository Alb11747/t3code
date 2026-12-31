import { EnvironmentRegistry } from "@t3tools/client-runtime/connection";
import { groupAccountHolds, releasedHoldKeys } from "@t3tools/client-runtime/state/accountHolds";
import {
  activeKeepWarmHold,
  keepWarmHoldActions,
  keepWarmHoldCopy,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import type { ThreadStructureTurnItem } from "@t3tools/client-runtime/state/models";
import {
  initialRunNowDraft,
  runNowDraftProblems,
  runNowOptions,
} from "@t3tools/client-runtime/state/runNowOptions";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
  selectEnvironmentQueryData,
} from "@t3tools/client-runtime/state/runtime";
import { createEnvironmentSessionAtoms } from "@t3tools/client-runtime/state/session";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  type AuthSessionState,
} from "@t3tools/contracts/auth";
import { EnvironmentId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import type { ThreadAccountRouting } from "@t3tools/contracts/threadAccount.fork";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { assert, describe, expect, it } from "vite-plus/test";

import { mSource } from "gt-i18n";
import { holdCardButtons } from "./holdCardButtons.fork.ts";
import { routePresentation } from "../../navigation/routePresentations.ts";

const threadId = ThreadId.make("held");
const runId = RunId.make("current");
const checkedAt = "2026-12-23T10:00:00.000Z";
const now = Date.parse(checkedAt);
const releaseAt = "2026-12-23T10:05:00.000Z";
const resetAt = "2026-12-23T12:00:00.000Z";
const account = (alias: string, weekly: number) => ({
  id: alias,
  driver: ProviderDriverKind.make("claudeAgent"),
  routerAlias: RouterAccountAlias.make(alias),
  usageLimits: {
    checkedAt,
    windows: [
      { id: "five_hour", kind: "session" as const, label: "5h", usedPercent: 20 },
      { id: "weekly", kind: "weekly" as const, label: "7d", usedPercent: weekly },
    ],
  },
});
const first = account("account-0000000000000001", 70);
const spare = account("account-0000000000000002", 25);
const accounts = {
  sourceId: UsageLimitSourceId.make("hub"),
  instanceId: ProviderInstanceId.make("claude"),
  accounts: [first, spare],
  next: null,
  owner: first.routerAlias,
};
const warm = {
  resetAt,
  releaseAt,
  account: first.routerAlias,
  routerReason: "protected_reserve",
  usageHoldOverride: true,
} satisfies ClaudeKeepWarmHold;
const pin = { ...warm, kind: "pin" } satisfies ClaudeKeepWarmHold;

function offlineRuntime() {
  return Atom.runtime(
    Layer.effect(EnvironmentRegistry.EnvironmentRegistry, Effect.fail("offline")),
  );
}

function notice(
  ordinal: number,
  keepWarm: ClaudeKeepWarmHold,
  status: "running" | "completed" = "running",
): ThreadStructureTurnItem {
  return {
    id: TurnItemId.make(`item-${ordinal}`),
    runId,
    threadId,
    type: "system_notice",
    message: "",
    ordinal,
    status,
    keepWarm,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    title: null,
    startedAt: null,
    completedAt: null,
    updatedAt: DateTime.makeUnsafe(checkedAt),
  };
}

function controls(hold: ClaudeKeepWarmHold) {
  return keepWarmHoldActions({ hold, accounts, model: "claude-sonnet-5-5", now });
}

describe("#284 cache-waits", () => {
  it("uses only the newest active run notice, retaining a completed release until the reset clears it", () => {
    const items = [notice(1, warm), { ...notice(2, pin), runId: RunId.make("elsewhere") }];
    const current = activeKeepWarmHold(items, runId);
    assert.isNotNull(current);
    expect(current).toEqual(warm);
    expect(keepWarmHoldCopy(current, String).title).toBe("Stalled · usage reserve");
    expect(controls(current)).toMatchObject({
      runNow: { kind: "override", untilReset: true },
      compact: true,
    });
    const released = { ...warm, released: true };
    items.push(notice(3, released, "completed"));
    expect(activeKeepWarmHold(items, runId)).toEqual(released);
    expect(activeKeepWarmHold(items, null)).toBeNull();
    items.push(notice(4, warm, "completed"));
    expect(activeKeepWarmHold(items, runId)).toBeNull();
  });

  it("keeps a pinned reserve distinct from live exhaustion even with a stale account reading", () => {
    const held = { ...pin, waitingForAccount: true } satisfies ClaudeKeepWarmHold;
    expect(keepWarmHoldCopy(held, String).title).toBe("Held · usage reserve");
    expect(controls(held)).toMatchObject({
      runNow: { kind: "override", untilReset: true },
      compact: false,
      allowFallback: false,
    });
    const spent = { ...held, accountSpent: true } satisfies ClaudeKeepWarmHold;
    expect(keepWarmHoldCopy(spent, String).title).toBe("Usage limit reached");
    expect(controls(spent)).toMatchObject({
      runNow: null,
      compact: false,
      switchAccount: true,
      allowFallback: true,
    });
    expect(
      keepWarmHoldActions({
        hold: { ...spent, resetUnknown: true, resetAt: releaseAt },
        accounts: null,
        model: null,
        now,
      }),
    ).toMatchObject({
      stopTurn: true,
      runNow: null,
      allowFallback: false,
      switchAccount: false,
      pause: false,
    });
    expect(controls({ ...warm, accountSpent: true })).toMatchObject({
      runNow: null,
      compact: false,
      allowFallback: false,
    });
  });

  it("targets only the run on the hold card and blocks actions on a read-only card", () => {
    const press: string[] = [];
    const hold = {
      ...pin,
      accountSpent: true,
      resetUnknown: true,
      resetAt: releaseAt,
    } satisfies ClaudeKeepWarmHold;
    const input = {
      hold,
      actions: keepWarmHoldActions({ hold, accounts: null, model: null, now }),
      activeRunId: runId,
      canSet: false,
      disabled: false,
      pauseInMore: false,
      onStop: (id: RunId) => {
        press.push(id);
      },
      act: (action: string) => {
        press.push(action);
      },
      options: () => {
        press.push("options");
      },
      switchAccount: () => {
        press.push("switch");
      },
      more: null,
    };
    const stop = holdCardButtons(input, mSource).find((b) => b.label === "Stop turn");
    assert.isDefined(stop);
    stop.onPress();
    expect(press).toEqual([runId]);
    const running = { ...warm, released: true, permanent: true } satisfies ClaudeKeepWarmHold;
    const edit = { ...input, hold: running, actions: controls(running) };
    const buttons = holdCardButtons(edit, mSource);
    expect(buttons.map((b) => b.label)).toEqual(["Change…", "Turn off"]);
    buttons[0]!.onPress();
    expect(press).toEqual([runId, "options"]);
    for (const card of [input, edit, { ...input, hold: warm, actions: controls(warm) }]) {
      for (const button of holdCardButtons({ ...card, disabled: true }, mSource)) {
        expect(button.disabled).toBe(true);
        button.onPress();
      }
    }
    expect(press).toEqual([runId, "options"]);
  });

  it("offers the options sheet without using the router recheck as the reset", () => {
    const unknown = { ...pin, resetUnknown: true, resetAt: releaseAt };
    const { runNow, pause, snooze } = controls(unknown);
    expect(pause || snooze).toBe(false);
    expect(runNow).toEqual({ kind: "override", untilReset: false });
    expect(routePresentation({ route: { name: "ThreadRunNow" } }).presentation).toBe("formSheet");
    const draft = initialRunNowDraft(runNow?.kind === "override" && runNow.untilReset, now);
    expect(runNowOptions(draft, now + 30_000)).toEqual({ expiresAt: "2026-12-23T11:00:30.000Z" });
    expect(runNowOptions(initialRunNowDraft(true, now), now)).toEqual({ untilReset: true });
    const custom = { ...draft, until: "time", endsAt: Date.parse(resetAt) } as const;
    expect(runNowOptions(custom, now)).toEqual({ expiresAt: resetAt });
    expect(runNowDraftProblems(custom, first, custom.endsAt).badTime).toBe(true);
    const capped = { ...draft, percent: 60 };
    expect(runNowDraftProblems(capped, first, now).alreadyAbove).toBe(true);
    const pool = { ...capped, scope: "overall", priorityFirst: true, until: "forever" } as const;
    expect(runNowDraftProblems(pool, first, now).alreadyAbove).toBe(false);
    expect(runNowOptions(pool, now)).toEqual({
      permanent: true,
      maxUsedPercent: 60,
      scope: "overall",
      tier: "priority",
    });
  });
});

describe("#284 account-choice", () => {
  it("keeps waiting pins and new holds visible across a partial account release", () => {
    const other = { id: ThreadId.make("other"), title: "other" };
    const held = {
      thread: { id: threadId, title: "held" },
      session: null,
      account: first.routerAlias,
      kind: "keep_warm",
      releaseAt,
      resetAt,
      runNow: true,
    } as const;
    const waiting = {
      ...held,
      thread: other,
      kind: "pin",
      runNow: undefined,
      accountSpent: true,
    } as const;
    const routing = { pins: [], held: [held, waiting] } satisfies ThreadAccountRouting;
    const [group] = groupAccountHolds(routing.held, new Set());
    assert.isDefined(group);
    expect(group.runnable).toBe(1);
    const ran = new Set(releasedHoldKeys(group.holds, { released: [threadId] }));
    expect(groupAccountHolds(routing.held, ran)).toEqual([
      { account: first.routerAlias, holds: [waiting], runnable: 0, atLimit: true },
    ]);
    expect(groupAccountHolds([{ ...held, releaseAt: resetAt }], ran)[0]?.runnable).toBe(1);
  });

  it("keeps an idle release visible to the thread and Usage from the same hub cache", () => {
    const query = createEnvironmentRpcQueryAtomFamily(offlineRuntime(), {
      tag: WS_METHODS.threadAccountRouting,
      label: "thread routing",
    });
    const target = {
      environmentId: EnvironmentId.make("phone"),
      input: { sourceId: accounts.sourceId },
    };
    const release = { thread: { id: threadId, title: "Idle" }, session: null, until: resetAt };
    const routing = { pins: [], releases: [release] } satisfies ThreadAccountRouting;
    const registry = AtomRegistry.make({
      initialValues: [
        Atom.initialValue(query(target), AsyncResult.success(routing), { skipInitialRun: true }),
      ],
    });
    try {
      const usage = query(target, "usage");
      const thread = query(target, "thread");
      expect(usage).not.toBe(thread);
      expect(selectEnvironmentQueryData(registry.get(usage))?.releases).toEqual([release]);
      expect(selectEnvironmentQueryData(registry.get(thread))?.releases).toEqual([release]);
      const other = query({ ...target, environmentId: EnvironmentId.make("other") }, "thread");
      expect(selectEnvironmentQueryData(registry.get(other))).toBeNull();
    } finally {
      registry.dispose();
    }
  });

  it("gates release, restore, account-wide Run now and pin removal per environment", () => {
    const runtime = offlineRuntime();
    const sessions = createEnvironmentSessionAtoms(runtime);
    const read = EnvironmentId.make("read");
    const write = EnvironmentId.make("write");
    const session = (id: EnvironmentId, permissions: AuthSessionState["permissions"]) =>
      Atom.initialValue(
        sessions.sessionStateAtom(id),
        AsyncResult.success({
          authenticated: true,
          auth: {
            policy: "remote-reachable",
            bootstrapMethods: [],
            sessionMethods: [],
            sessionCookieName: "session",
          },
          scopes: [AuthOrchestrationOperateScope],
          permissions,
        } satisfies AuthSessionState),
        { skipInitialRun: true },
      );
    const registry = AtomRegistry.make({
      initialValues: [
        session(read, [AuthOrchestrationReadScope]),
        session(write, [AuthOrchestrationOperateScope]),
      ],
    });
    try {
      for (const tag of [
        WS_METHODS.claudeKeepWarmAction,
        WS_METHODS.claudeKeepWarmAccountRelease,
        WS_METHODS.threadAccountSet,
        WS_METHODS.threadAccountMarginClear,
      ] as const) {
        const command = createEnvironmentRpcCommand(runtime, { tag, label: tag });
        expect(registry.get(command.permissionAtom(read)), tag).toBe(false);
        expect(registry.get(command.permissionAtom(write)), tag).toBe(true);
      }
    } finally {
      registry.dispose();
    }
  });
});
