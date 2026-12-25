import { presentThreadShell } from "@t3tools/client-runtime/state/models";
import { groupThreadsByReportTo } from "@t3tools/client-runtime/state/report-folders";
import { isThreadWorking as isSidebarThreadWorking } from "@t3tools/client-runtime/state/thread-inbox";
import { describe, expect, it } from "vite-plus/test";
import {
  resolveThreadListRowStatus,
  resolveThreadListStatus,
} from "@t3tools/client-runtime/state/thread-status";
import { resolveThreadStatusPill, sidebarProjectThreadWindow } from "./Sidebar.logic";
import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import { EnvironmentId, EventId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { makeThreadFixture } from "../test-fixtures";
import { secondRowId, sweptThreadKeys } from "./sidebar/sidebarRowId.fork";
const localEnvironmentId = EnvironmentId.make("environment-local");

describe("resolveThreadStatusPill", () => {
  const baseThread = {
    hasActionableProposedPlan: false,
    hasPendingApprovals: false,
    hasPendingUserInput: false,
    interactionMode: "plan" as const,
    latestRun: null,
    lastVisitedAt: undefined,
    runtime: {
      status: "running" as const,
      providerName: "Codex",
      providerInstanceId: ProviderInstanceId.make("codex"),
      activeRunId: "turn-1" as never,
      lastError: null,
      updatedAt: "2026-03-09T10:00:00.000Z",
    },
  };

  it("shows an active thread wait without a pulse and resumes Working when it ends", () => {
    const blocked = { ...baseThread, blockedOnThreadWait: true };
    expect(resolveThreadListStatus(blocked)).toBe("waiting");
    expect(resolveThreadStatusPill({ thread: blocked })).toMatchObject({
      label: "Waiting",
      pulse: false,
    });
    const stalledChild = { stalledSubagentThreadIds: [ThreadId.make("child")] };
    // The parent is not itself stalled or held; only its subagent's wait is.
    expect(resolveThreadStatusPill({ thread: { ...blocked, ...stalledChild } })).toMatchObject({
      label: "Subagent waiting",
      pulse: false,
    });

    const resumed = { ...blocked, blockedOnThreadWait: false };
    expect(resolveThreadListStatus(resumed)).toBe("working");
    expect(resolveThreadStatusPill({ thread: resumed })).toMatchObject({
      label: "Working",
      pulse: true,
    });
    // Its own work comes first once it stops waiting on the held child.
    expect(resolveThreadStatusPill({ thread: { ...resumed, ...stalledChild } })).toMatchObject({
      label: "Working",
    });
  });

  it("keeps a quota-held Codex run in the inbox with a waiting status", () => {
    const base = makeThreadFixture();
    const source = {
      ...base.source,
      activeRunId: RunId.make("held-codex-run"),
      latestRunId: RunId.make("held-codex-run"),
      status: "waiting" as const,
      activityRunStatus: "waiting" as const,
    };
    const unheld = presentThreadShell(base.environmentId, source);
    const held = presentThreadShell(base.environmentId, {
      ...source,
      codexUsageHold: { token: EventId.make("quota-hold"), reason: "usage-limit", resetAt: null },
    });
    expect(resolveThreadListRowStatus(unheld)).toBe("working");
    expect(resolveThreadListRowStatus(held)).toBe("waiting");
    expect(isSidebarThreadWorking(held)).toBe(false);
    expect(resolveThreadStatusPill({ thread: held })).toMatchObject({
      label: "Waiting for Codex quota",
      pulse: false,
    });
  });

  it("shows a start T3 is still holding as waiting to launch, not connecting", () => {
    const base = makeThreadFixture();
    const starting = {
      ...base.source,
      activeRunId: RunId.make("held-start"),
      latestRunId: RunId.make("held-start"),
      status: "starting" as const,
      activityRunStatus: "starting" as const,
    };
    const held = presentThreadShell(base.environmentId, {
      ...starting,
      startHeld: { reason: "usage_limit", until: "2026-12-26T22:15:00.000Z" },
    });
    expect(resolveThreadListRowStatus(held)).toBe("waiting");
    expect(resolveThreadStatusPill({ thread: held })).toMatchObject({
      label: "Waiting to launch",
      pulse: false,
    });
    const launched = presentThreadShell(base.environmentId, starting);
    expect(resolveThreadListRowStatus(launched)).toBe("working");
    expect(resolveThreadStatusPill({ thread: launched })?.label).toBe("Connecting");
  });

  it("shows a mark on the row while the thread still counts as working", () => {
    const base = makeThreadFixture();
    const source = {
      ...base.source,
      activeRunId: RunId.make("marked"),
      latestRunId: RunId.make("marked"),
      status: "running" as const,
      activityRunStatus: "running" as const,
      needsAttention: { reason: "Sign in", at: "2026-12-22T15:00:00.000Z" },
    };
    const marked = presentThreadShell(base.environmentId, source);
    expect(resolveThreadListRowStatus(marked)).toBe("action");
    expect(resolveThreadStatusPill({ thread: marked })?.label).toBe("Needs you");
    expect(resolveThreadListStatus(marked)).toBe("working");
    expect(isSidebarThreadWorking(marked)).toBe(true);
    const asking = { ...marked, hasPendingApprovals: true };
    expect(resolveThreadListRowStatus(asking)).toBe("approval");
    const cleared = presentThreadShell(base.environmentId, { ...source, needsAttention: null });
    expect(resolveThreadListRowStatus(cleared)).toBe("working");
  });
});

it.each([
  { name: "in a collapsed project", collapsed: true },
  { name: "beyond the project preview", collapsed: false },
])("keeps a reporter top-level when its owner is $name", ({ collapsed }) => {
  const filler = { id: ThreadId.make("other"), environmentId: localEnvironmentId };
  const owner = { id: ThreadId.make("coordinator"), environmentId: localEnvironmentId };
  const reporter = {
    id: ThreadId.make("reporter"),
    environmentId: localEnvironmentId,
    reportTo: { threadId: owner.id },
  };
  const window = (showAll: boolean, collapsed: boolean) =>
    sidebarProjectThreadWindow({
      threads: [filler, owner],
      previewCount: 1,
      routeThreadKey: null,
      showAll,
      collapsed,
    });
  const groupWithVisibleOwners = (visible: readonly (typeof owner)[]) =>
    groupThreadsByReportTo({
      threads: [filler, owner, reporter],
      isOwnerShown: (thread) => visible.includes(thread),
      isOwnerSnoozed: () => false,
      staysTopLevel: () => false,
      expandedOwnerKeys: new Set(),
    });
  const key = scopedThreadKey(scopeThreadRef(reporter.environmentId, reporter.id));
  expect(groupWithVisibleOwners(window(false, collapsed).threads).nestedKeys.has(key)).toBe(false);
  expect(groupWithVisibleOwners(window(true, false).threads).nestedKeys.has(key)).toBe(true);
});

describe("sweptThreadKeys", () => {
  it("sweeps the rows on screen when a thread is drawn in Needs you and in Leads", () => {
    const rowIds = ["asking", secondRowId("lead-2"), "lead-1", "lead-2", "plain"];
    const sweep = (originRowId: string, targetRowId: string) =>
      sweptThreadKeys({ rowIds, originRowId, targetRowId, canApply: () => true });
    // Lead 1 lies between the threads' main rows, but not between the rows swept.
    expect(sweep("asking", secondRowId("lead-2"))).toEqual(["asking", "lead-2"]);
    expect(sweep("lead-2", "plain")).toEqual(["lead-2", "plain"]);
    expect(sweep(secondRowId("lead-2"), "lead-2")).toEqual(["lead-2", "lead-1"]);
  });
});
