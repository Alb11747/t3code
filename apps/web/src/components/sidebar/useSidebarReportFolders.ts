import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import {
  groupThreadsByReportTo,
  toggleReportFolderExpanded,
  type ReportFolder,
} from "@t3tools/client-runtime/state/report-folders";
import * as Schema from "effect/Schema";

import { useClientSettings } from "../../hooks/useSettings";
import { useLocalStorage } from "../../hooks/useLocalStorage";
import { useUiStateStore } from "../../uiStateStore";
import {
  resolveSidebarFolderDot,
  resolveSidebarThreadStatus,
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
  readonly pinnedThreads: EnvironmentThreadShell[];
  readonly activeThreads: EnvironmentThreadShell[];
  readonly workingThreads: EnvironmentThreadShell[];
  readonly snoozedThreads: EnvironmentThreadShell[];
  readonly settledThreads: EnvironmentThreadShell[];
};

const keyOf = (thread: EnvironmentThreadShell) =>
  scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));

// Pinned threads keep their place in Pinned; ones that need the user stay where they will see them.
const staysTopLevel = (thread: EnvironmentThreadShell) => {
  if (thread.pinnedAt != null) return true;
  const status = resolveSidebarThreadStatus(thread);
  return status === "approval" || status === "input" || status === "request";
};

/**
 * Fork: folds threads that report to a listed thread into a folder drawn under its row. A thread
 * joins a folder from any section, but only while its owner's row is on screen: an owner in a
 * closed shelf leaves its threads where they are. Project folders keep each project's threads.
 */
export function useSidebarReportFolders<Partition extends SidebarSectionLists>(
  partition: Partition,
  input: {
    readonly workingShelfOpen: boolean;
    readonly snoozedShelfOpen: boolean;
    readonly settledShelfOpen: boolean;
    readonly settledVisibleCount: number;
    readonly projectFolders: boolean;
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
  const shownOwners = new Set<EnvironmentThreadShell>([
    ...partition.pinnedThreads,
    ...partition.activeThreads,
    ...(input.workingShelfOpen ? partition.workingThreads : []),
    ...(input.snoozedShelfOpen ? partition.snoozedThreads : []),
    ...(input.settledShelfOpen ? partition.settledThreads.slice(0, input.settledVisibleCount) : []),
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
        isOwnerShown: (owner) => shownOwners.has(owner),
        staysTopLevel,
        canNest: input.projectFolders
          ? (owner, child) =>
              owner.environmentId === child.environmentId && owner.projectId === child.projectId
          : undefined,
        expandedOwnerKeys: new Set(expandedOwnerKeys),
        keepVisibleKey: input.routeThreadKey,
      })
    : null;
  const nestedKeys = grouping?.nestedKeys;
  // A folder row still acts like the section it came from (settle, unsettle, wake).
  const reportSectionByKey = new Map<string, SidebarSection>();
  // A closed folder's unread and attention states show on its owner's row, the nearest visible.
  const reportDotByOwnerKey = new Map<string, SidebarReportFolderDot>();
  if (grouping !== null && grouping.folderByOwnerKey.size > 0) {
    for (const folder of grouping.folderByOwnerKey.values()) {
      const hidden = folder.children.filter((child) => !folder.visibleChildren.includes(child));
      const dot = resolveSidebarFolderDot(
        hidden.map((thread) => ({
          ...thread,
          lastVisitedAt: resolveThreadLastVisitedAt(
            thread.lastVisitedAt,
            localLastVisitedAtById[keyOf(thread)],
          ),
        })),
      );
      if (dot !== null) reportDotByOwnerKey.set(folder.ownerKey, dot);
    }
    for (const [threads, section] of [
      [partition.pinnedThreads, "pinned"],
      [partition.activeThreads, "active"],
      [partition.workingThreads, "working"],
      [partition.snoozedThreads, "snoozed"],
      [partition.settledThreads, "settled"],
    ] as const) {
      for (const thread of threads) reportSectionByKey.set(keyOf(thread), section);
    }
  }
  // Lists keep their identity when nothing nests, so memoized consumers stay quiet.
  const unnested = (threads: EnvironmentThreadShell[]) =>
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
    reportSectionByKey: reportSectionByKey.size > 0 ? reportSectionByKey : NO_SECTIONS,
    reportDotByOwnerKey: reportDotByOwnerKey.size > 0 ? reportDotByOwnerKey : NO_DOTS,
    toggleReportFolder: (ownerKey: string) =>
      setExpandedOwnerKeys((current) => toggleReportFolderExpanded(current, ownerKey)),
  };
}
