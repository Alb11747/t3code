import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import {
  groupThreadsByReportTo,
  reportFoldMenuState,
  toggleReportFolderExpanded,
  type ReportFolderThread,
} from "./reportFolders.fork.ts";

const environmentId = EnvironmentId.make("env");

type TestThread = ReportFolderThread & {
  readonly needsUser?: boolean;
  readonly working?: boolean;
};

const thread = (id: string, reportTo?: string, extra: Partial<TestThread> = {}): TestThread => ({
  environmentId,
  id: ThreadId.make(id),
  ...(reportTo === undefined ? {} : { reportTo: { threadId: ThreadId.make(reportTo) } }),
  ...extra,
});

const key = (id: string) => `${environmentId}:${id}`;

const group = (
  threads: ReadonlyArray<TestThread>,
  options: {
    readonly hidden?: ReadonlyArray<string>;
    readonly snoozed?: ReadonlyArray<string>;
    readonly expanded?: ReadonlyArray<string>;
    readonly keep?: string;
  } = {},
) =>
  groupThreadsByReportTo({
    threads,
    isOwnerShown: (owner) => !(options.hidden ?? []).includes(owner.id),
    isOwnerSnoozed: (owner) => (options.snoozed ?? []).includes(owner.id),
    staysTopLevel: (candidate, ownerSnoozed) =>
      candidate.needsUser === true || (ownerSnoozed && candidate.working === true),
    expandedOwnerKeys: new Set((options.expanded ?? []).map(key)),
    keepVisibleKey: options.keep === undefined ? null : key(options.keep),
  });

const childIds = (folder: { readonly children: ReadonlyArray<TestThread> } | undefined) =>
  folder?.children.map((child) => child.id);

describe("groupThreadsByReportTo", () => {
  it("nests reporting threads under their owner in list order, closed by default", () => {
    const grouping = group([thread("b", "owner"), thread("owner"), thread("a", "owner")]);
    const folder = grouping.folderByOwnerKey.get(key("owner"));
    expect(childIds(folder)).toEqual(["b", "a"]);
    expect(folder?.expanded).toBe(false);
    expect(folder?.visibleChildren).toEqual([]);
    expect([...grouping.nestedKeys]).toEqual([key("b"), key("a")]);
  });

  it("draws every child of an open folder and only the kept child of a closed one", () => {
    const threads = [thread("owner"), thread("a", "owner"), thread("b", "owner")];
    expect(
      childIds({
        children: group(threads, { expanded: ["owner"] }).folderByOwnerKey.get(key("owner"))!
          .visibleChildren,
      }),
    ).toEqual(["a", "b"]);
    expect(
      childIds({
        children: group(threads, { keep: "b" }).folderByOwnerKey.get(key("owner"))!.visibleChildren,
      }),
    ).toEqual(["b"]);
  });

  it("keeps a thread that needs the user at the top level and in the folder", () => {
    const grouping = group([thread("owner"), thread("asking", "owner", { needsUser: true })]);
    expect(childIds(grouping.folderByOwnerKey.get(key("owner")))).toEqual(["asking"]);
    expect(grouping.nestedKeys.has(key("asking"))).toBe(false);
  });

  it("leaves a thread at the top level when its owner is missing or settled out of view", () => {
    const missing = group([thread("orphan", "gone")]);
    expect(missing.folderByOwnerKey.size).toBe(0);
    expect(missing.nestedKeys.size).toBe(0);

    const hidden = group([thread("owner"), thread("child", "owner")], { hidden: ["owner"] });
    expect(hidden.folderByOwnerKey.size).toBe(0);
    expect(hidden.nestedKeys.size).toBe(0);
  });

  it("hides a snoozed owner's finished threads with it", () => {
    const threads = [
      thread("owner"),
      thread("finished", "owner"),
      thread("open", "owner"),
      thread("asking", "owner", { needsUser: true }),
      thread("working", "owner", { working: true }),
    ];
    const closed = group(threads, { hidden: ["owner"], snoozed: ["owner"], keep: "open" });
    expect(closed.folderByOwnerKey.size).toBe(0);
    expect([...closed.nestedKeys]).toEqual([key("finished")]);

    // With the Snoozed shelf open the folder draws the open thread.
    const shown = group(threads, { snoozed: ["owner"], keep: "open" });
    expect([...shown.nestedKeys]).toEqual([key("finished"), key("open")]);
    expect(childIds(shown.folderByOwnerKey.get(key("owner")))).toEqual([
      "finished",
      "open",
      "asking",
      "working",
    ]);
  });

  it("nests a lineage-only worker under the matching environment's owner", () => {
    const other = EnvironmentId.make("other");
    const child = thread("child", undefined, {
      reportTo: { threadId: ThreadId.make("owner"), environmentId: other, on: "never" },
    });
    const localOwner = thread("owner");
    const peerOwner = thread("owner", undefined, { environmentId: other });
    expect(group([localOwner, child]).nestedKeys.size).toBe(0);
    const grouping = group([localOwner, peerOwner, child]);
    expect(grouping.folderByOwnerKey.has(key("owner"))).toBe(false);
    expect(childIds(grouping.folderByOwnerKey.get(`${other}:owner`))).toEqual(["child"]);
    expect(grouping.nestedKeys.has(key("child"))).toBe(true);
  });

  it("keeps a coordinator at the top with its own reporting folder", () => {
    const grouping = group([thread("root"), thread("middle", "root"), thread("leaf", "middle")]);
    expect(grouping.folderByOwnerKey.has(key("root"))).toBe(false);
    expect(childIds(grouping.folderByOwnerKey.get(key("middle")))).toEqual(["leaf"]);
    expect([...grouping.nestedKeys]).toEqual([key("leaf")]);
  });

  it("keeps coordinators visible when their reporters are outside the list scope", () => {
    const threads = [thread("owner"), thread("coordinator", "owner")];
    const grouping = groupThreadsByReportTo({
      threads,
      reporters: [...threads, thread("worker", "coordinator")],
      isOwnerShown: () => true,
      isOwnerSnoozed: () => false,
      staysTopLevel: () => false,
      expandedOwnerKeys: new Set(),
    });
    expect(grouping.nestedKeys.size).toBe(0);
  });

  it("nests under the nearest shown owner when the top one is hidden", () => {
    const grouping = group([thread("root"), thread("middle", "root"), thread("leaf", "middle")], {
      hidden: ["root"],
    });
    expect(childIds(grouping.folderByOwnerKey.get(key("middle")))).toEqual(["leaf"]);
    expect(grouping.nestedKeys.has(key("middle"))).toBe(false);
  });

  it("keeps both coordinators visible in a reporting cycle", () => {
    const grouping = group([thread("a", "b"), thread("b", "a")]);
    expect(grouping.folderByOwnerKey.size).toBe(0);
    expect(grouping.nestedKeys.size).toBe(0);
  });

  it("lists the reporting threads of an owner that does not fold at the top level", () => {
    const grouping = group([
      thread("main", undefined, { foldChildren: false }),
      thread("domain", "main"),
      thread("worker", "domain"),
      thread("other-worker", "domain"),
    ]);
    expect(grouping.folderByOwnerKey.has(key("main"))).toBe(false);
    expect(childIds(grouping.folderByOwnerKey.get(key("domain")))).toEqual([
      "worker",
      "other-worker",
    ]);
    expect([...grouping.nestedKeys]).toEqual([key("worker"), key("other-worker")]);
  });

  it("respects canNest", () => {
    const grouping = groupThreadsByReportTo({
      threads: [thread("owner"), thread("child", "owner")],
      isOwnerShown: () => true,
      isOwnerSnoozed: () => false,
      staysTopLevel: () => false,
      canNest: () => false,
      expandedOwnerKeys: new Set(),
    });
    expect(grouping.folderByOwnerKey.size).toBe(0);
  });
});

describe("toggleReportFolderExpanded", () => {
  it("opens a closed folder and closes an open one", () => {
    expect(toggleReportFolderExpanded([key("a")], key("b"))).toEqual([key("a"), key("b")]);
    expect(toggleReportFolderExpanded([key("a"), key("b")], key("a"))).toEqual([key("b")]);
  });
});

describe("reportFoldMenuState", () => {
  it("offers the toggle only to owners, and keeps it while it is on", () => {
    const threads = [thread("owner"), thread("child", "owner"), thread("lone")];
    expect(reportFoldMenuState(threads[0]!, threads)).toBe(false);
    expect(reportFoldMenuState(threads[2]!, threads)).toBeUndefined();
    expect(reportFoldMenuState(thread("lone", undefined, { foldChildren: false }), threads)).toBe(
      true,
    );
  });
});
