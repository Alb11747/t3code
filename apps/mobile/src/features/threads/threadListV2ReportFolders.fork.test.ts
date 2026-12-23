import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  buildThreadListItems,
  buildThreadListRowItems,
} from "@t3tools/client-runtime/state/thread-list";
import {
  resolveThreadListV2ReportRollup,
  visibleThreadListThreads,
} from "@t3tools/client-runtime/state/thread-list-report-folders";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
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
  options: { readonly expanded?: ReadonlyArray<string>; readonly folders?: boolean } = {},
) {
  return buildThreadListItems({
    threads,
    environmentId: null,
    searchQuery: "",
    now: NOW,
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
