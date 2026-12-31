import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  buildThreadListItems,
  buildThreadListRowItems,
  getThreadListOrderedSection,
  partitionThreadList,
} from "@t3tools/client-runtime/state/thread-list";
import {
  resolveThreadListV2ReportRollup,
  visibleThreadListThreads,
  threadListJumpRows,
  threadArrangementShelves,
  toggleLeadHeading,
  initialLeadDisclosure,
} from "@t3tools/client-runtime/state/thread-list-report-folders";
import {
  computeThreadMoveAvailability,
  createPendingThreadOrder,
  createThreadMovePlanner,
  reconcilePendingThreadOrder,
} from "@t3tools/client-runtime/state/thread-order";
import { EnvironmentId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import { makeThreadShellFixture } from "../../test-fixtures";

const environmentId = EnvironmentId.make("environment-1");
const NOW = "2026-06-02T00:00:00.000Z";
const key = (id: string) => `${environmentId}:${id}`;

function thread(
  id: string,
  input: Partial<EnvironmentThreadShell> & { readonly reportsTo?: string } = {},
): EnvironmentThreadShell {
  const { reportsTo, ...rest } = input;
  return makeThreadShellFixture({
    environmentId,
    id: ThreadId.make(id),
    title: id,
    ...(reportsTo === undefined ? {} : { reportTo: { threadId: ThreadId.make(reportsTo) } }),
    ...rest,
  });
}

function layout(
  threads: ReadonlyArray<EnvironmentThreadShell>,
  options: {
    readonly expanded?: ReadonlyArray<string>;
    readonly folders?: boolean;
    readonly snoozedOpen?: boolean;
    readonly selected?: string;
  } = {},
) {
  return buildThreadListItems({
    threads,
    environmentId: null,
    searchQuery: "",
    now: NOW,
    snoozedShelfExpanded: options.snoozedOpen === true,
    selectedThreadKey: options.selected === undefined ? null : key(options.selected),
    reportFolders:
      options.folders === false
        ? null
        : { expandedOwnerKeys: new Set((options.expanded ?? []).map(key)) },
  });
}

const ids = (items: ReadonlyArray<{ readonly thread: EnvironmentThreadShell }>) =>
  items.map((item) => item.thread.id);

describe("thread list reporting-thread folders", () => {
  it("folds a reporting thread under its owner, closed by default", () => {
    const result = layout([thread("owner"), thread("child", { reportsTo: "owner" })]);
    expect(ids(result.items)).toEqual(["owner"]);
    expect(result.items[0]?.reportFolder).toEqual({
      ownerKey: key("owner"),
      count: 1,
      expanded: false,
      rollup: null,
    });
    const listItems = buildThreadListRowItems({ items: result.items, pendingTasks: [] });
    expect(listItems.map((item) => item.type)).toEqual(["list-thread", "list-report-folder"]);
  });

  it("lists an open folder's threads right after the owner, not movable", () => {
    const result = layout(
      [thread("owner"), thread("other"), thread("child", { reportsTo: "owner" })],
      { expanded: ["owner"] },
    );
    const ownerIndex = result.items.findIndex((item) => item.thread.id === "owner");
    expect(result.items[ownerIndex + 1]).toMatchObject({
      reportChild: true,
      thread: { id: "child" },
    });
    expect(result.items.filter((item) => item.thread.id === "child")).toHaveLength(1);
    const listItems = buildThreadListRowItems({
      items: result.items,
      pendingTasks: [],
      moveAvailability: new Map([[key("child"), { canMoveUp: true, canMoveDown: true }]]),
    });
    const child = listItems.find((item) => item.key === `list-report-child:${key("child")}`);
    expect(child).toMatchObject({ canMoveUp: false, canMoveDown: false });
  });

  it("keeps a thread that needs the user at the top level and rolls it up when closed", () => {
    const result = layout([
      thread("owner"),
      thread("child", { reportsTo: "owner", hasPendingApprovals: true }),
    ]);
    expect(ids(result.items).sort()).toEqual(["child", "owner"]);
    const owner = result.items.find((item) => item.thread.id === "owner");
    expect(owner?.reportFolder?.rollup).toBe("approval");
  });

  it("draws a top-level thread a second time in an open folder under its own key", () => {
    const result = layout(
      [thread("owner"), thread("child", { reportsTo: "owner", hasPendingApprovals: true })],
      { expanded: ["owner"] },
    );
    const keys = buildThreadListRowItems({ items: result.items, pendingTasks: [] }).map(
      (item) => item.key,
    );
    expect(new Set(keys).size).toBe(keys.length);
    expect(keys).toContain(`list-report-child:${key("child")}`);
    expect(keys).toContain(`list-thread:${key("child")}`);
    expect(result.items.find((item) => item.reportFolder)?.reportFolder?.rollup).toBeNull();
  });

  it("keeps open reporting folders inside their project and selects each thread once", () => {
    const project = ProjectId.make("first");
    const otherProject = ProjectId.make("second");
    const owner = thread("owner", { projectId: project });
    const child = thread("child", {
      projectId: project,
      reportsTo: "owner",
      hasPendingApprovals: true,
    });
    const other = thread("other", { projectId: otherProject });
    const result = buildThreadListItems({
      threads: [owner, child, other],
      environmentId: null,
      searchQuery: "",
      now: NOW,
      projectFolders: {
        groups: [project, otherProject].map((projectId) => ({
          key: projectId,
          memberProjectRefs: [{ environmentId, projectId }],
        })),
        collapsedKeys: new Set(),
        showAllKeys: new Set(),
      },
      reportFolders: { expandedOwnerKeys: new Set([key("owner")]) },
    });
    const rows = buildThreadListRowItems({
      items: result.items,
      projectFolders: result.projectFolders ?? null,
      pendingTasks: [],
    });
    const rowKeys = rows.map((row) => row.key);
    const ownerIndex = rowKeys.indexOf(`list-thread:${key("owner")}`);
    expect(rowKeys.slice(ownerIndex, ownerIndex + 3)).toEqual([
      `list-thread:${key("owner")}`,
      `list-report-folder:${key("owner")}`,
      `list-report-child:${key("child")}`,
    ]);
    expect(rowKeys.slice(-2)).toEqual([
      `list-project-folder:${otherProject}`,
      `list-thread:${key("other")}`,
    ]);
    expect(
      visibleThreadListThreads(rows)
        .map(({ id }) => id)
        .sort(),
    ).toEqual(["child", "other", "owner"]);
  });

  it("folds nothing under an owner that keeps its reporting threads at the top", () => {
    const result = layout([
      thread("main", { foldChildren: false }),
      thread("coordinator", { reportsTo: "main" }),
      thread("worker", { reportsTo: "coordinator" }),
    ]);
    expect(ids(result.items).sort()).toEqual(["coordinator", "main"]);
    expect(result.items.find((item) => item.thread.id === "main")?.reportFolder).toBeUndefined();
    expect(result.items.find((item) => item.thread.id === "coordinator")?.reportFolder?.count).toBe(
      1,
    );
  });

  it("takes a settled reporting thread out of the settled count and keeps its slim look", () => {
    const settled = thread("child", {
      reportsTo: "owner",
      settledOverride: "settled",
      settledAt: "2026-06-01T12:00:00.000Z",
    });
    const closed = layout([thread("owner"), settled]);
    expect(closed.settledCount).toBe(0);
    expect(closed.settledShelfHeaderIndex).toBeNull();
    const open = layout([thread("owner"), settled], { expanded: ["owner"] });
    expect(open.items.find((item) => item.thread.id === "child")?.variant).toBe("slim");
  });

  describe("with a snoozed owner", () => {
    const runtime = (
      status: "running" | "failed",
      lastErrorClass?: "usage_limit",
    ): EnvironmentThreadShell["runtime"] => ({
      status,
      activeRunId: null,
      providerInstanceId: ProviderInstanceId.make("codex"),
      providerName: "Codex",
      lastError: null,
      ...(lastErrorClass === undefined ? {} : { lastErrorClass }),
      updatedAt: "2026-06-01T12:00:00.000Z",
    });
    const owner = thread("owner", {
      snoozedUntil: "2026-06-03T00:00:00.000Z",
      snoozedAt: "2026-06-01T13:00:00.000Z",
    });
    const reports = [
      thread("finished", { reportsTo: "owner" }),
      thread("limited", { reportsTo: "owner", runtime: runtime("failed", "usage_limit") }),
      thread("settled", {
        reportsTo: "owner",
        settledOverride: "settled",
        settledAt: "2026-06-01T12:00:00.000Z",
      }),
      thread("working", { reportsTo: "owner", runtime: runtime("running") }),
      thread("asking", { reportsTo: "owner", hasPendingUserInput: true }),
      thread("pinned", { reportsTo: "owner", pinnedAt: "2026-06-01T12:00:00.000Z" }),
    ];

    it("hides finished reports with it and keeps the others at the top", () => {
      const result = layout([owner, ...reports]);
      expect(ids(result.items).sort()).toEqual(["asking", "pinned", "working"]);
      expect(result.snoozedCount).toBe(1);
      expect(result.settledCount).toBe(0);
    });

    it("lists the same reports at the top when the Snoozed shelf opens", () => {
      const result = layout([owner, ...reports], { snoozedOpen: true });
      expect(ids(result.items).sort()).toEqual(["asking", "owner", "pinned", "working"]);
      const row = result.items.find((item) => item.thread.id === "owner");
      expect(row?.reportFolder?.count).toBe(reports.length);
    });

    it("keeps the open thread listed", () => {
      const result = layout([owner, ...reports], { selected: "finished" });
      expect(ids(result.items)).toContain("finished");
    });

    it("folds the reports under the owner again once it wakes", () => {
      const awake = { ...owner, snoozedUntil: "2026-06-01T23:00:00.000Z" };
      const result = layout([awake, ...reports]);
      expect(ids(result.items).sort()).toEqual(["asking", "owner", "pinned"]);
    });
  });

  it("lists every thread at the top when folders are off", () => {
    const result = layout([thread("owner"), thread("child", { reportsTo: "owner" })], {
      folders: false,
    });
    expect(ids(result.items).sort()).toEqual(["child", "owner"]);
    expect(result.items.some((item) => item.reportFolder !== undefined)).toBe(false);
  });
});

describe("resolveThreadListV2ReportRollup", () => {
  it("shows the most urgent hidden state", () => {
    expect(
      resolveThreadListV2ReportRollup([
        { status: "working", unread: false },
        { status: "ready", unread: true },
        { status: "failed", unread: false },
      ]),
    ).toBe("failed");
    expect(
      resolveThreadListV2ReportRollup([
        { status: "working", unread: false },
        { status: "ready", unread: true },
      ]),
    ).toBe("done");
    expect(resolveThreadListV2ReportRollup([{ status: "ready", unread: false }])).toBeNull();
  });
});

describe("mobile Leads and Needs you", () => {
  const lead = thread("lead", {
    lead: true,
    pinnedAt: NOW,
    lastVisitedAt: "2026-06-01T09:00:00.000Z",
    latestUserMessageRun: {
      status: "completed",
      sentAt: "2026-06-01T09:30:00.000Z",
      completedAt: "2026-06-01T09:40:00.000Z",
    },
    remoteWorking: true,
  });
  const owner = thread("owner", { reportsTo: "lead", hasPendingUserInput: true });
  const worker = thread("worker", { reportsTo: "owner", remoteWorking: true });
  const settled = thread("settled", {
    reportsTo: "owner",
    settledOverride: "settled",
    settledAt: "2026-06-01T12:00:00.000Z",
  });
  function mobile(
    threads: readonly EnvironmentThreadShell[],
    expanded = true,
    selected?: string,
    expandedDoneKeys?: ReadonlySet<string>,
  ) {
    const result = buildThreadListItems({
      threads,
      now: NOW,
      environmentId: null,
      searchQuery: "",
      workingShelfEnabled: true,
      leadsExpanded: expanded,
      ...(expandedDoneKeys && { expandedDoneKeys }),
      selectedThreadKey: selected ? key(selected) : null,
      reportFolders: { expandedOwnerKeys: new Set([key("lead")]) },
    });
    return { result, rows: buildThreadListRowItems({ ...result, pendingTasks: [] }) };
  }

  it("counts workers at every depth once, leaving urgent workers both selectable and under Leads", () => {
    const other = thread("other", { lead: true, leadOrderKey: "AAA" });
    const { rows, result } = mobile(
      [lead, owner, worker, settled, other, thread("plain")],
      true,
      undefined,
      new Set([`list-lead-done:${key("lead")}`]),
    );
    expect(result.workingCount).toBe(0);
    expect(result.settledCount).toBe(0);
    expect(ids(result.items)).toEqual(["plain"]);
    expect(rows.slice(0, 7).map((row) => row.key)).toEqual([
      "list-needs-you",
      `list-needs-you:${key("owner")}`,
      "list-leads",
      `list-thread:${key("other")}`,
      `list-thread:${key("lead")}`,
      `list-report-folder:${key("lead")}`,
      `list-report-child:${key("worker")}`,
    ]);
    expect(rows[1]).toMatchObject({
      item: { leadRow: { kind: "needs-you", leadTitle: lead.title } },
    });
    expect(rows[4]).toMatchObject({ item: { leadRow: { kind: "lead", runningCount: 1 } } });
    for (const index of [6, 7, 9]) {
      expect(rows[index]).toMatchObject({
        type: "list-thread",
        item: { reportChild: true },
        reorderSupported: false,
      });
    }
    expect(rows[8]).toMatchObject({ section: "done", count: 1, expanded: true });
    expect(rows[9]).toMatchObject({ item: { reportChild: true, thread: { id: "settled" } } });
    expect(rows[10]).toMatchObject({ section: "threads" });
    expect(new Set(rows.map((row) => row.key)).size).toBe(rows.length);
    expect(visibleThreadListThreads(rows)).toHaveLength(6);
  });

  it("leaves an older question ahead of a fresh completion and keeps selected finished work visible", () => {
    const fresh = thread("fresh", {
      reportsTo: "lead",
      latestRun: {
        runId: RunId.make("run-fresh"),
        status: "completed",
        requestedAt: "2026-06-01T23:00:00.000Z",
        startedAt: "2026-06-01T23:00:00.000Z",
        completedAt: NOW,
        assistantMessageId: null,
      },
    });
    // A completed run is not enough to fold a worker that currently needs an answer.
    const question = {
      ...owner,
      latestRun: {
        ...fresh.latestRun!,
        runId: RunId.make("previous-answer"),
        requestedAt: "2026-05-01T00:00:00.000Z",
        startedAt: "2026-05-01T00:00:00.000Z",
        completedAt: "2026-05-01T00:01:00.000Z",
      },
    };
    const threads = [lead, fresh, question, settled];
    const { rows } = mobile(threads);
    const done = rows.at(-1);
    expect(rows.at(-2)).toMatchObject({ item: { reportChild: true, thread: { id: "owner" } } });
    expect(done).toMatchObject({ section: "done", count: 2, expanded: false });
    expect(visibleThreadListThreads(rows).map((item) => item.id)).toEqual(["owner", "lead"]);
    if (done?.type !== "list-lead-heading") throw new Error("Missing Done disclosure");
    const open = toggleLeadHeading(initialLeadDisclosure, done);
    const expanded = mobile(threads, true, undefined, open.expandedDoneKeys);
    expect(expanded.rows.slice(-3).map((row) => row.key)).toEqual([
      done.key,
      `list-report-child:${key("fresh")}`,
      `list-report-child:${key("settled")}`,
    ]);
    expect(toggleLeadHeading(open, done)).toEqual(initialLeadDisclosure);
    const selected = mobile(threads, true, "fresh");
    expect(selected.rows.at(-1)).toMatchObject({ section: "done", count: 1, expanded: false });
    expect(
      selected.rows.filter((row) => row.key === `list-report-child:${key("fresh")}`),
    ).toHaveLength(1);
    expect(mobile(threads, false, "fresh").rows.at(-1)).toMatchObject({
      item: { thread: { id: "fresh" } },
    });
  });

  it("gives one jump to the main row in Leads, falling back to Needs you when folded", () => {
    const urgentLead = { ...lead, hasPendingApprovals: true };
    const threads = [urgentLead, owner, worker, thread("plain")];
    const { result } = mobile(threads);
    const rows = buildThreadListRowItems({ ...result, pendingTasks: [{ key: "pending" }] });
    expect(threadListJumpRows(rows).map((row) => row.key)).toEqual([
      `list-thread:${key("lead")}`,
      `list-report-child:${key("worker")}`,
      `list-report-child:${key("owner")}`,
      "list-pending",
      `list-thread:${key("plain")}`,
    ]);
    const folded = mobile(threads, false, "owner");
    expect(threadListJumpRows(folded.rows).map((row) => row.key)).toEqual([
      `list-needs-you:${key("lead")}`,
      `list-needs-you:${key("owner")}`,
      `list-thread:${key("plain")}`,
    ]);
  });

  it("keeps placed workers and questions out of arrangement, respecting the folder preference", () => {
    const plain = thread("plain");
    const threads = [lead, owner, worker, settled, plain];
    const options = { threads, now: NOW, section: "active" } as const;
    expect(getThreadListOrderedSection(options)).toEqual([plain]);
    expect(
      getThreadListOrderedSection({ ...options, foldLeadWorkers: false })
        .map((row) => row.id)
        .sort(),
    ).toEqual(["plain", "worker"]);
    const partition = partitionThreadList(options);
    expect(threadArrangementShelves(partition, threads).settled).toEqual([]);
    expect(threadArrangementShelves(partition, threads, false).settled).toEqual([settled]);
  });

  it("moves a worker as an ordinary row when its lead is outside the environment filter", () => {
    const other = EnvironmentId.make("environment-2");
    const one = thread("one", { pinnedAt: NOW, pinOrderKey: "gn" });
    const two = thread("two", {
      pinnedAt: NOW,
      pinOrderKey: "tn",
      reportTo: { environmentId: other, threadId: lead.id },
    });
    const threads = [one, { ...lead, environmentId: other, pinOrderKey: "nb" }, two];
    const section = "pinned";
    const scope = { environmentId };
    const layout = {
      ...scope,
      threads,
      now: NOW,
      searchQuery: "",
      leadsExpanded: true,
      reportFolders: { expandedOwnerKeys: new Set<string>() },
    };
    expect(ids(buildThreadListItems(layout).items)).toEqual(["one", "two"]);
    expect(getThreadListOrderedSection({ threads, section, now: NOW })).toEqual([one]);
    const ordered = getThreadListOrderedSection({ ...layout, section });
    expect(ordered).toEqual([one, two]);
    const input = {
      ordered,
      section,
      allThreads: threads,
      reorderableEnvironmentIds: new Set([environmentId]),
    } as const;
    const moves = computeThreadMoveAvailability(input);
    expect(moves.get(key("one"))?.canMoveDown).toBe(true);
    expect(moves.get(key("two"))?.canMoveUp).toBe(true);
    const assignments = createThreadMovePlanner(input)(key("two"), "up");
    if (!assignments) throw new Error("Missing filtered move");
    expect(assignments.map(({ id }) => id)).toEqual([key("two")]);
    const pendingOrder = createPendingThreadOrder({
      scope,
      section,
      ordered,
      movedId: key("two"),
      direction: "up",
      assignments,
    });
    expect(ids(buildThreadListItems({ ...layout, pendingOrder }).items)).toEqual(["two", "one"]);
  });

  it("keeps an optimistic Arrange move when a narrower filter hides another participant", () => {
    const one = thread("one", { pinnedAt: NOW, pinOrderKey: "gn" });
    const hidden = thread("hidden", {
      environmentId: EnvironmentId.make("other"),
      pinnedAt: NOW,
      pinOrderKey: "nn",
    });
    const two = thread("two", { pinnedAt: NOW, pinOrderKey: "tn" });
    const threads = [one, hidden, two];
    const section = "pinned";
    const ordered = getThreadListOrderedSection({ threads, section, now: NOW });
    const pendingOrder = createPendingThreadOrder({
      section,
      ordered,
      movedId: key("two"),
      direction: { targetId: key("one"), placement: "before" },
      assignments: [{ id: key("two"), orderKey: "bn" }],
    });
    const visible = { threads, now: NOW, environmentId, searchQuery: "", pendingOrder };
    expect(ids(buildThreadListItems(visible).items)).toEqual(["two", "one"]);
    // A broader view must not push unrelated pins to the bottom either.
    const scoped = createPendingThreadOrder({
      scope: { environmentId },
      section,
      ordered: [one, two],
      movedId: key("two"),
      direction: "up",
      assignments: [{ id: key("two"), orderKey: "bn" }],
    });
    const broad = buildThreadListItems({
      ...visible,
      threads: [{ ...hidden, pinOrderKey: "an" }, one, two],
      environmentId: null,
      pendingOrder: scoped,
    });
    expect(ids(broad.items)).toEqual(["hidden", "two", "one"]);
    // A real membership change still invalidates the optimistic order.
    expect(ids(buildThreadListItems({ ...visible, threads: [one, two] }).items)).toEqual([
      "one",
      "two",
    ]);
  });

  it("moves between visible pins across a lead and holds the new order until confirmed", () => {
    const one = thread("one", { pinnedAt: NOW, pinOrderKey: "gn" });
    const two = thread("two", { pinnedAt: NOW, pinOrderKey: "tn" });
    const threads = [one, { ...lead, pinOrderKey: "nb" }, two];
    const section = "pinned";
    const ordered = getThreadListOrderedSection({ threads, section, now: NOW });
    expect(ordered.map((row) => row.id)).toEqual(["one", "two"]);
    const input = {
      ordered,
      section,
      allThreads: threads,
      reorderableEnvironmentIds: new Set([environmentId]),
    } as const;
    expect(computeThreadMoveAvailability(input).get(key("two"))?.canMoveUp).toBe(true);
    const assignments = createThreadMovePlanner(input)(key("two"), "up");
    if (!assignments) throw new Error("Missing move");
    expect(assignments.map(({ id }) => id)).toEqual([key("two")]);
    const pendingOrder = createPendingThreadOrder({
      section,
      ordered,
      movedId: key("two"),
      direction: "up",
      assignments,
    });
    const layout = {
      threads,
      now: NOW,
      environmentId: null,
      searchQuery: "",
      leadsExpanded: true,
      reportFolders: { expandedOwnerKeys: new Set<string>() },
    };
    expect(ids(buildThreadListItems({ ...layout, pendingOrder }).items)).toEqual(["two", "one"]);
    expect(reconcilePendingThreadOrder(pendingOrder, ordered)).toBe(pendingOrder);
    expect(
      reconcilePendingThreadOrder(
        pendingOrder,
        getThreadListOrderedSection({
          section,
          now: NOW,
          threads: [one, { ...lead, lead: false }, two],
        }),
      ),
    ).toBeNull();
    const updated = threads.map((row) =>
      row === two ? { ...row, pinOrderKey: assignments[0]!.orderKey } : row,
    );
    expect(ids(buildThreadListItems({ ...layout, threads: updated }).items)).toEqual([
      "two",
      "one",
    ]);
    expect(
      reconcilePendingThreadOrder(
        { ...pendingOrder, commandsComplete: true },
        getThreadListOrderedSection({ threads: updated, section, now: NOW }),
      ),
    ).toBeNull();
  });

  it("keeps an unread answer on a closed working lead and preserves a selected grandchild", () => {
    const threads = [lead, owner, worker];
    const { rows } = mobile(threads, false);
    expect(rows).toHaveLength(3);
    expect(rows[2]).toMatchObject({ section: "leads", count: 1, expanded: false, unread: true });
    expect(mobile([{ ...lead, lastVisitedAt: NOW }], false).rows[0]).toMatchObject({
      unread: false,
    });
    const selected = mobile(threads, false, "worker");
    expect(visibleThreadListThreads(selected.rows).map((entry) => entry.id)).toEqual([
      "owner",
      "lead",
      "worker",
    ]);
  });

  it("keeps an ordinary request only in Needs you, even when its owner folder is open", () => {
    const { rows } = mobile([{ ...lead, lead: false }, owner]);
    expect(rows.map((row) => row.key)).toEqual([
      "list-needs-you",
      `list-needs-you:${key("owner")}`,
      "list-threads",
      `list-thread:${key("lead")}`,
    ]);
  });
});
