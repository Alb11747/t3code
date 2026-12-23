import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import {
  groupThreadsByReportTo,
  toggleReportFolderExpanded,
  type ReportFolder,
} from "@t3tools/client-runtime/state/report-folders";
import {
  resolveThreadListRowStatus,
  resolveThreadListStatus,
} from "@t3tools/client-runtime/state/thread-status";
import * as Schema from "effect/Schema";
import { useState } from "react";

import { useClientSettings } from "../../hooks/useSettings";
import { useLocalStorage } from "../../hooks/useLocalStorage";
import { useUiStateStore } from "../../uiStateStore";
import {
  resolveSidebarFolderDot,
  resolveThreadLastVisitedAt,
  type SidebarSection,
} from "../Sidebar.logic";

export type SidebarReportFolderDot = ReturnType<typeof resolveSidebarFolderDot>;

const REPORT_FOLDERS_EXPANDED_KEY = "t3code:sidebar:report-folders-expanded";
const NO_FOLDERS: ReadonlyMap<string, ReportFolder<EnvironmentThreadShell>> = new Map();
const ExpandedOwnerKeys = Schema.Array(Schema.String);
const NO_SECTIONS: ReadonlyMap<string, SidebarSection> = new Map();
const NO_DOTS: ReadonlyMap<string, SidebarReportFolderDot> = new Map();

type SidebarSectionLists = {
  readonly pinnedThreads: readonly EnvironmentThreadShell[];
  readonly activeThreads: readonly EnvironmentThreadShell[];
  readonly workingThreads: readonly EnvironmentThreadShell[];
  readonly snoozedThreads: readonly EnvironmentThreadShell[];
  readonly settledThreads: readonly EnvironmentThreadShell[];
};

const keyOf = (thread: EnvironmentThreadShell) =>
  scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));

// Pinned threads keep their place in Pinned; ones that need the user stay where they will see them.
const staysTopLevel = (thread: EnvironmentThreadShell) => {
  if (thread.pinnedAt != null || thread.source.needsAttention != null) return true;
  const status = resolveThreadListStatus(thread);
  return status === "approval" || status === "input" || status === "request";
};

function hasUnopenedActivity(
  thread: Pick<EnvironmentThreadShell, "latestRun"> & {
    readonly lastVisitedAt?: string | null | undefined;
  },
) {
  if (!thread.lastVisitedAt) return true;
  const run = thread.latestRun;
  const activityAt = run?.completedAt ?? run?.startedAt ?? run?.requestedAt;
  if (!activityAt) return false;
  return Date.parse(activityAt) > Date.parse(thread.lastVisitedAt);
}

/**
 * Splits a folder's on-screen children into current and done, and picks the dot its owner row
 * shows for the children the folder hides. Done uses the row status, so a failure the user has
 * already opened folds away like a success.
 */
export function splitReportFolder(
  folder: Pick<ReportFolder<EnvironmentThreadShell>, "children" | "visibleChildren">,
  input: {
    readonly sectionOf: (thread: EnvironmentThreadShell) => SidebarSection | undefined;
    readonly routeThreadKey: string | null;
    readonly doneExpanded: boolean;
    readonly localLastVisitedAtById: Readonly<Record<string, string | undefined>>;
  },
) {
  const current: EnvironmentThreadShell[] = [];
  const done: EnvironmentThreadShell[] = [];
  // Rows read the effective visit, which falls back to local visits on older servers.
  const seen = (thread: EnvironmentThreadShell) => ({
    ...thread,
    lastVisitedAt:
      resolveThreadLastVisitedAt(
        thread.lastVisitedAt,
        input.localLastVisitedAtById[keyOf(thread)],
      ) ?? null,
  });
  const hidden: Array<ReturnType<typeof seen>> = [];
  const visible = new Set(folder.visibleChildren);
  for (const child of folder.children) {
    if (!visible.has(child)) {
      hidden.push(seen(child));
      continue;
    }
    const completed =
      keyOf(child) !== input.routeThreadKey &&
      (input.sectionOf(child) === "settled" ||
        child.latestRun?.status === "completed" ||
        child.latestRun?.status === "failed") &&
      resolveThreadListRowStatus(seen(child)) === "ready";
    if (completed) {
      done.push(child);
      if (!input.doneExpanded) hidden.push(seen(child));
    } else {
      current.push(child);
    }
  }
  // Only an unsettled child with activity the user has not opened lights the dot.
  const unopened = hidden
    .filter((thread) => input.sectionOf(thread) !== "settled")
    .filter(hasUnopenedActivity);
  // The shared helper needs a visit to call a completion unread; a never-opened child is unread too.
  const dot =
    resolveSidebarFolderDot(unopened) ??
    (unopened.some(
      (thread) => !thread.lastVisitedAt && resolveThreadListRowStatus(thread) === "ready",
    )
      ? "unread"
      : null);
  return { current, done, dot };
}

/**
 * Fork: folds threads that report to a listed thread into a folder drawn under its row. A thread
 * joins a folder from any section, but only while its owner's row is on screen: an owner in a
 * closed section leaves its threads where they are.
 */
export function useSidebarReportFolders<Partition extends SidebarSectionLists>(
  partition: Partition,
  input: {
    readonly workingShelfOpen: boolean;
    readonly snoozedShelfOpen: boolean;
    readonly shownSettledOwners: ReadonlyArray<EnvironmentThreadShell>;
    readonly reporters: ReadonlyArray<EnvironmentThreadShell>;
    readonly shownActiveOwners: ReadonlyArray<EnvironmentThreadShell>;
    readonly routeThreadKey: string | null;
  },
) {
  const enabled = useClientSettings((settings) => settings.sidebarReportFoldersEnabled);
  const localLastVisitedAtById = useUiStateStore((state) => state.threadLastVisitedAtById);
  const [expandedOwnerKeys, setExpandedOwnerKeys] = useLocalStorage(
    REPORT_FOLDERS_EXPANDED_KEY,
    [],
    ExpandedOwnerKeys,
  );
  const [expandedDoneOwnerKeys, setExpandedDoneOwnerKeys] = useState<ReadonlySet<string>>(
    () => new Set(),
  );
  const shownOwners = new Set<EnvironmentThreadShell>([
    ...partition.pinnedThreads,
    ...input.shownActiveOwners,
    ...(input.workingShelfOpen ? partition.workingThreads : []),
    ...(input.snoozedShelfOpen ? partition.snoozedThreads : []),
    ...input.shownSettledOwners,
  ]);
  const grouping = enabled
    ? groupThreadsByReportTo({
        threads: [
          ...partition.pinnedThreads,
          ...partition.activeThreads,
          ...partition.workingThreads,
          ...partition.snoozedThreads,
          ...partition.settledThreads,
        ],
        reporters: input.reporters.filter((thread) => thread.archivedAt === null),
        isOwnerShown: (owner) => shownOwners.has(owner),
        staysTopLevel,
        expandedOwnerKeys: new Set(expandedOwnerKeys),
        keepVisibleKey: input.routeThreadKey,
      })
    : null;
  const nestedKeys = grouping?.nestedKeys;
  // A folder row still acts like the section it came from (settle, unsettle, wake).
  const reportSectionByKey = new Map<string, SidebarSection>();
  // A closed folder's unread and attention states show on its owner's row, the nearest visible.
  const reportDotByOwnerKey = new Map<string, SidebarReportFolderDot>();
  const reportChildrenByOwnerKey = new Map<
    string,
    {
      current: EnvironmentThreadShell[];
      done: EnvironmentThreadShell[];
      doneExpanded: boolean;
    }
  >();
  if (grouping !== null && grouping.folderByOwnerKey.size > 0) {
    for (const [threads, section] of [
      [partition.pinnedThreads, "pinned"],
      [partition.activeThreads, "active"],
      [partition.workingThreads, "working"],
      [partition.snoozedThreads, "snoozed"],
      [partition.settledThreads, "settled"],
    ] as const) {
      for (const thread of threads) reportSectionByKey.set(keyOf(thread), section);
    }
    for (const folder of grouping.folderByOwnerKey.values()) {
      const doneExpanded = expandedDoneOwnerKeys.has(folder.ownerKey);
      const { current, done, dot } = splitReportFolder(folder, {
        sectionOf: (thread) => reportSectionByKey.get(keyOf(thread)),
        routeThreadKey: input.routeThreadKey,
        doneExpanded,
        localLastVisitedAtById,
      });
      reportChildrenByOwnerKey.set(folder.ownerKey, { current, done, doneExpanded });
      if (dot !== null) reportDotByOwnerKey.set(folder.ownerKey, dot);
    }
  }
  // Lists keep their identity when nothing nests, so memoized consumers stay quiet.
  const unnested = (threads: readonly EnvironmentThreadShell[]) =>
    nestedKeys === undefined || nestedKeys.size === 0
      ? threads
      : threads.filter((thread) => !nestedKeys.has(keyOf(thread)));
  return {
    ...partition,
    pinnedThreads: unnested(partition.pinnedThreads),
    activeThreads: unnested(partition.activeThreads),
    workingThreads: unnested(partition.workingThreads),
    snoozedThreads: unnested(partition.snoozedThreads),
    settledThreads: unnested(partition.settledThreads),
    reportFolders: grouping?.folderByOwnerKey ?? NO_FOLDERS,
    reportChildrenByOwnerKey,
    toggleDoneReports: (ownerKey: string) =>
      setExpandedDoneOwnerKeys(
        (current) => new Set(toggleReportFolderExpanded([...current], ownerKey)),
      ),
    reportSectionByKey: reportSectionByKey.size > 0 ? reportSectionByKey : NO_SECTIONS,
    reportDotByOwnerKey: reportDotByOwnerKey.size > 0 ? reportDotByOwnerKey : NO_DOTS,
    toggleReportFolder: (ownerKey: string) =>
      setExpandedOwnerKeys((current) => toggleReportFolderExpanded(current, ownerKey)),
  };
}
