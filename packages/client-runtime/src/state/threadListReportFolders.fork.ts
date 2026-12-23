import { groupThreadsByReportTo } from "./reportFolders.fork.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import type { DerivedThreadListShelves } from "./threadList.ts";
import type {
  ThreadListItem,
  ThreadListLayout,
  ThreadListPendingTask,
  ThreadListRowItem,
} from "./threadListLayout.ts";
import {
  hasUnseenCompletion,
  resolveThreadListRowStatus,
  resolveThreadListStatus,
  type ThreadListStatus,
} from "./threadStatus.ts";

/**
 * Fork: a closed reporting-thread folder's most urgent hidden state, shown on its folder row so a
 * thread that needs the user is not lost inside it. Matches the web sidebar's folder dot order.
 */
export type ThreadListV2ReportRollup =
  | "approval"
  | "input"
  | "request"
  | "limited"
  | "failed"
  | "done"
  | "working";

export interface ThreadListV2ReportFolder {
  readonly ownerKey: string;
  readonly count: number;
  readonly expanded: boolean;
  readonly rollup: ThreadListV2ReportRollup | null;
}

/** Fork: the chevron row under an owner that opens its reporting-thread folder. */
export interface ThreadListReportFolderListItem extends ThreadListV2ReportFolder {
  readonly type: "list-report-folder";
  readonly key: string;
}

const ROLLUP_ORDER: ReadonlyArray<ThreadListV2ReportRollup> = [
  "approval",
  "input",
  "request",
  "limited",
  "failed",
  "done",
  "working",
];

export function resolveThreadListV2ReportRollup(
  hidden: ReadonlyArray<{ readonly status: ThreadListStatus; readonly unread: boolean }>,
): ThreadListV2ReportRollup | null {
  const states = new Set<string>();
  for (const child of hidden) {
    states.add(child.status === "preparing" ? "working" : child.status);
    // Rows show Done only for ready threads, so the folder follows the same rule.
    if (child.status === "ready" && child.unread) states.add("done");
  }
  return ROLLUP_ORDER.find((state) => states.has(state)) ?? null;
}

/** Threads the user must see stay at the top level as well as in their folder. */
function threadListV2ReportStaysTopLevel(
  thread: Pick<EnvironmentThreadShell, "pinnedAt" | "source">,
  status: ThreadListStatus,
): boolean {
  return (
    thread.pinnedAt != null ||
    thread.source.needsAttention != null ||
    status === "approval" ||
    status === "input" ||
    status === "request"
  );
}

type Threads = ReadonlyArray<EnvironmentThreadShell>;

interface ThreadListSections {
  readonly pinned: Threads;
  readonly active: Threads;
  readonly working: Threads;
  readonly snoozed: Threads;
  readonly settled: Threads;
  readonly shelves: DerivedThreadListShelves<EnvironmentThreadShell>;
}

const threadKey = (thread: EnvironmentThreadShell) => `${thread.environmentId}:${thread.id}`;

/**
 * Takes the threads that fold under an owner out of the list's sections and shelf counts. `place`
 * then draws them under their owners in the finished layout, keeping their own section's look; the
 * owner may sit in any section. Without `reportFolders`, or with nothing to fold, both change nothing.
 */
export function foldThreadListReports(
  input: ThreadListSections & {
    readonly reportFolders: { readonly expandedOwnerKeys: ReadonlySet<string> } | null | undefined;
    /** Every loaded thread, including ones outside the current project. */
    readonly threads: Threads;
    /** The active threads on screen; project folders hide some. */
    readonly shownActive: () => Threads;
    readonly selectedThreadKey: string | null;
    readonly wokeAt: (thread: EnvironmentThreadShell) => string | null;
  },
): ThreadListSections & { readonly place: (layout: ThreadListLayout) => ThreadListLayout } {
  const { shelves } = input;
  if (input.reportFolders == null) return { ...input, place: (layout) => layout };
  const shownOwners = new Set([
    ...input.pinned,
    ...input.shownActive(),
    ...shelves.visibleWorkingThreads,
    ...shelves.visibleSnoozedThreads,
    ...shelves.renderedSettledThreads,
  ]);
  const { nestedKeys, folderByOwnerKey } = groupThreadsByReportTo({
    threads: [
      ...input.pinned,
      ...input.active,
      ...input.working,
      ...input.snoozed,
      ...input.settled,
    ],
    reporters: input.threads.filter((thread) => thread.archivedAt === null),
    isOwnerShown: (owner) => shownOwners.has(owner),
    staysTopLevel: (thread) =>
      threadListV2ReportStaysTopLevel(thread, resolveThreadListStatus(thread)),
    expandedOwnerKeys: input.reportFolders.expandedOwnerKeys,
    keepVisibleKey: input.selectedThreadKey,
  });
  if (folderByOwnerKey.size === 0) return { ...input, place: (layout) => layout };

  const unnested = (threads: Threads) =>
    nestedKeys.size === 0
      ? threads
      : threads.filter((thread) => !nestedKeys.has(threadKey(thread)));
  const working = unnested(input.working);
  const snoozed = unnested(input.snoozed);
  const settled = unnested(input.settled);
  const visibleSettledThreads = unnested(shelves.visibleSettledThreads);
  // Settled threads that are not loaded stay in the count.
  const settledCount = shelves.settledCount - (input.settled.length - settled.length);

  const snoozedSet = new Set(input.snoozed);
  const settledSet = new Set(input.settled);
  const childRow = (thread: EnvironmentThreadShell): ThreadListItem => {
    const isSnoozed = snoozedSet.has(thread);
    const slim = isSnoozed || settledSet.has(thread);
    return {
      thread,
      variant: slim ? "slim" : "card",
      snoozed: isSnoozed,
      pinned: !slim && thread.pinnedAt != null,
      wokeAt: slim ? null : input.wokeAt(thread),
      isLast: false,
      reportChild: true,
    };
  };

  const place = (layout: ThreadListLayout): ThreadListLayout => {
    const items: ThreadListItem[] = [];
    // Where each row landed, so the layout's row indexes can follow it.
    const starts: number[] = [];
    for (const row of layout.items) {
      starts.push(items.length);
      const folder = folderByOwnerKey.get(threadKey(row.thread));
      if (folder === undefined) {
        items.push(row);
        continue;
      }
      const hidden = folder.children.filter((child) => !folder.visibleChildren.includes(child));
      items.push({
        ...row,
        isLast: false,
        reportFolder: {
          ownerKey: folder.ownerKey,
          count: folder.children.length,
          expanded: folder.expanded,
          rollup: resolveThreadListV2ReportRollup(
            hidden.map((child) => ({
              status: resolveThreadListRowStatus(child),
              unread: hasUnseenCompletion(child),
            })),
          ),
        },
      });
      items.push(...folder.visibleChildren.map(childRow));
    }
    const last = items.at(-1);
    if (last) items[items.length - 1] = { ...last, isLast: true };
    const moved = (index: number) => starts[index] ?? items.length;
    const movedHeader = (index: number | null) => (index === null ? null : moved(index));
    return {
      ...layout,
      items,
      projectFolders:
        layout.projectFolders?.map((folder) => {
          const startIndex = moved(folder.startIndex);
          const rowCount = moved(folder.startIndex + folder.rowCount) - startIndex;
          return { ...folder, startIndex, rowCount };
        }) ?? null,
      workingShelfHeaderIndex: movedHeader(layout.workingShelfHeaderIndex),
      snoozedShelfHeaderIndex: movedHeader(layout.snoozedShelfHeaderIndex),
      settledShelfHeaderIndex: movedHeader(layout.settledShelfHeaderIndex),
      groupHeadings: (layout.groupHeadings ?? []).map((placement) => ({
        ...placement,
        index: moved(placement.index),
      })),
    };
  };

  return {
    pinned: unnested(input.pinned),
    active: unnested(input.active),
    working,
    snoozed,
    settled,
    shelves: {
      // Unfiltered: it decides whether another page of settled threads loads.
      listedSettledThreads: shelves.listedSettledThreads,
      visibleSettledThreads,
      renderedSettledThreads: unnested(shelves.renderedSettledThreads),
      visibleSnoozedThreads: unnested(shelves.visibleSnoozedThreads),
      visibleWorkingThreads: unnested(shelves.visibleWorkingThreads),
      workingCount: working.length,
      snoozedCount: snoozed.length,
      settledCount,
      hiddenSettledCount: Math.max(0, settledCount - visibleSettledThreads.length),
    },
    place,
  };
}

/** Adds each owner's folder row between the owner and its open folder's threads. */
export function withThreadListReportFolderRows<P extends ThreadListPendingTask>(
  rows: ReadonlyArray<ThreadListRowItem<P>>,
): ReadonlyArray<ThreadListRowItem<P>> {
  return rows.flatMap((row): ThreadListRowItem<P>[] => {
    const folder = row.type === "list-thread" ? row.item.reportFolder : undefined;
    return folder === undefined
      ? [row]
      : [
          row,
          { type: "list-report-folder", key: `list-report-folder:${folder.ownerKey}`, ...folder },
        ];
  });
}

/** The threads the list draws, once each: one that needs the user also sits in its open folder. */
export function visibleThreadListThreads(
  items: ReadonlyArray<ThreadListRowItem>,
): EnvironmentThreadShell[] {
  const byKey = new Map<string, EnvironmentThreadShell>();
  for (const item of items) {
    if (item.type !== "list-thread") continue;
    const { thread } = item.item;
    byKey.set(threadKey(thread), thread);
  }
  return [...byKey.values()];
}
