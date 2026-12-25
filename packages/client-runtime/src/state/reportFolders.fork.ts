import { scopedThreadKey, scopeThreadRef } from "../environment/scoped.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import { resolveThreadListStatus } from "./threadStatus.ts";

export type ReportFolderThread = Pick<
  EnvironmentThreadShell,
  "environmentId" | "id" | "reportTo" | "foldChildren"
>;

export interface ReportFolder<T> {
  readonly ownerKey: string;
  /** Every thread in the folder, in list order; the owner's count. */
  readonly children: ReadonlyArray<T>;
  readonly expanded: boolean;
  /** What the list draws under the owner: all children when open, else only the kept one. */
  readonly visibleChildren: ReadonlyArray<T>;
}

export interface ReportFolderGrouping<T> {
  /** Threads drawn only inside a folder; lists leave them out of the top level. */
  readonly nestedKeys: ReadonlySet<string>;
  readonly folderByOwnerKey: ReadonlyMap<string, ReportFolder<T>>;
}

const threadKeyOf = (thread: ReportFolderThread) =>
  scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));

/** The scoped key matches an owner only when its environment is represented in the list. */
export function reportOwnerKey(
  thread: Pick<ReportFolderThread, "environmentId" | "reportTo">,
): string | null {
  const reportTo = thread.reportTo;
  if (reportTo == null) return null;
  return scopedThreadKey(
    scopeThreadRef(reportTo.environmentId ?? thread.environmentId, reportTo.threadId),
  );
}

const EMPTY_GROUPING: ReportFolderGrouping<never> = {
  nestedKeys: new Set(),
  folderByOwnerKey: new Map(),
};

/**
 * Whether a reporter is drawn at the top level as well as in its folder: one the user pinned or must
 * answer. A snoozed owner cannot show its folder's state, so its unfinished reporters stay up too.
 */
export function reportStaysTopLevel(thread: EnvironmentThreadShell, ownerSnoozed: boolean) {
  if (thread.pinnedAt != null || thread.source.needsAttention != null) return true;
  const status = resolveThreadListStatus(thread);
  return ownerSnoozed
    ? status !== "ready" && status !== "failed" && status !== "limited"
    : status === "approval" || status === "input" || status === "request";
}

/**
 * Groups leaf reporters (in display order) under their owners. A thread nests only while its owner is
 * listed and shown; a thread that `staysTopLevel` is drawn at the top level as well. Folders start
 * closed; `keepVisibleKey` (the open thread) stays drawn in a closed folder.
 */
export function groupThreadsByReportTo<T extends ReportFolderThread>(input: {
  readonly threads: ReadonlyArray<T>;
  /** All loaded reporters, including threads outside the current project or search. */
  readonly reporters?: ReadonlyArray<ReportFolderThread>;
  readonly isOwnerShown: (owner: T) => boolean;
  readonly isOwnerSnoozed: (owner: T) => boolean;
  /** Listed in its folder and at the top; see `reportStaysTopLevel`. */
  readonly staysTopLevel: (thread: T, ownerSnoozed: boolean) => boolean;
  /** The owner a thread folds under, when that is not simply the thread it reports to. */
  readonly ownerKeyOf?: ((thread: ReportFolderThread) => string | null) | undefined;
  readonly canNest?: ((owner: T, child: T) => boolean) | undefined;
  readonly expandedOwnerKeys: ReadonlySet<string>;
  readonly keepVisibleKey?: string | null | undefined;
}): ReportFolderGrouping<T> {
  const { threads, ownerKeyOf = reportOwnerKey } = input;
  const ownerKeys = new Set<string>();
  for (const thread of input.reporters ?? threads) {
    const ownerKey = ownerKeyOf(thread);
    if (ownerKey !== null && ownerKey !== threadKeyOf(thread)) ownerKeys.add(ownerKey);
  }
  if (ownerKeys.size === 0) return EMPTY_GROUPING;
  const byKey = new Map(threads.map((thread) => [threadKeyOf(thread), thread]));
  const nestedKeys = new Set<string>();
  const childrenByOwnerKey = new Map<string, T[]>();
  for (const thread of threads) {
    const key = threadKeyOf(thread);
    // Coordinators have their own folder on the main list.
    if (ownerKeys.has(key)) continue;
    const ownerKey = ownerKeyOf(thread);
    if (ownerKey === null || ownerKey === key) continue;
    const owner = byKey.get(ownerKey);
    if (
      owner === undefined ||
      owner.foldChildren === false ||
      input.canNest?.(owner, thread) === false
    )
      continue;
    const ownerSnoozed = input.isOwnerSnoozed(owner);
    const staysTopLevel = input.staysTopLevel(thread, ownerSnoozed);
    if (!input.isOwnerShown(owner)) {
      // Not for a settled owner: it never wakes to bring back a failed or limited reporter.
      if (ownerSnoozed && !staysTopLevel && key !== input.keepVisibleKey) nestedKeys.add(key);
      continue;
    }
    const children = childrenByOwnerKey.get(ownerKey);
    if (children === undefined) childrenByOwnerKey.set(ownerKey, [thread]);
    else children.push(thread);
    if (!staysTopLevel) nestedKeys.add(key);
  }
  const folderByOwnerKey = new Map<string, ReportFolder<T>>();
  for (const [ownerKey, children] of childrenByOwnerKey) {
    const expanded = input.expandedOwnerKeys.has(ownerKey);
    folderByOwnerKey.set(ownerKey, {
      ownerKey,
      children,
      expanded,
      visibleChildren: expanded
        ? children
        : children.filter((child) => threadKeyOf(child) === input.keepVisibleKey),
    });
  }
  return { nestedKeys, folderByOwnerKey };
}

/** Opens a closed folder or closes an open one; the saved keys list the open folders. */
export function toggleReportFolderExpanded(
  expandedOwnerKeys: ReadonlyArray<string>,
  ownerKey: string,
): ReadonlyArray<string> {
  return expandedOwnerKeys.includes(ownerKey)
    ? expandedOwnerKeys.filter((key) => key !== ownerKey)
    : [...expandedOwnerKeys, ownerKey];
}

/**
 * The thread menu's "Show reporting threads at top level" state: undefined hides the item for a
 * thread nothing reports to (unless it is already on), else whether its folder is turned off.
 */
export function reportFoldMenuState(
  thread: ReportFolderThread,
  threads: ReadonlyArray<ReportFolderThread>,
): boolean | undefined {
  if (thread.foldChildren === false) return true;
  const ownerKey = threadKeyOf(thread);
  return threads.some((candidate) => reportOwnerKey(candidate) === ownerKey) ? false : undefined;
}
