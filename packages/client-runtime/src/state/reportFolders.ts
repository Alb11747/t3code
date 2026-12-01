import { scopedThreadKey, scopeThreadRef } from "../environment/scoped.ts";
import type { EnvironmentThreadShell } from "./models.ts";

/**
 * Fork: thread lists fold threads that report to another thread (`reportTo`) into a folder under
 * that owner's row. Folders are one level deep: a thread reporting to a nested thread joins the
 * folder of the owner it ends up under. An owner with `foldChildren: false` (a main coordinator)
 * folds nothing, so its reporting threads stay top-level rows with folders of their own.
 */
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

/** The listed owner's key, or null when there is none or it lives on another environment. */
function reportOwnerKey(thread: ReportFolderThread): string | null {
  const reportTo = thread.reportTo;
  if (reportTo == null || reportTo.environmentId !== undefined) return null;
  return scopedThreadKey(scopeThreadRef(thread.environmentId, reportTo.threadId));
}

const EMPTY_GROUPING: ReportFolderGrouping<never> = {
  nestedKeys: new Set(),
  folderByOwnerKey: new Map(),
};

/**
 * Groups `threads` (in display order) under their owners. A thread nests only while its owner is
 * listed and shown; a thread that `staysTopLevel` is drawn at the top level as well. Folders start
 * closed; `keepVisibleKey` (the open thread) stays drawn in a closed folder.
 */
export function groupThreadsByReportTo<T extends ReportFolderThread>(input: {
  readonly threads: ReadonlyArray<T>;
  readonly isOwnerShown: (owner: T) => boolean;
  /** A thread that needs the user, or one they pinned: listed in its folder and at the top. */
  readonly staysTopLevel: (thread: T) => boolean;
  readonly canNest?: ((owner: T, child: T) => boolean) | undefined;
  readonly expandedOwnerKeys: ReadonlySet<string>;
  readonly keepVisibleKey?: string | null | undefined;
}): ReportFolderGrouping<T> {
  const { threads } = input;
  if (!threads.some((thread) => reportOwnerKey(thread) !== null)) return EMPTY_GROUPING;
  const byKey = new Map<string, T>();
  for (const thread of threads) byKey.set(threadKeyOf(thread), thread);
  // The top-level row each thread is drawn under (itself when top-level); null while resolving,
  // so a reporting cycle ends at the thread it was entered from.
  const topByKey = new Map<string, T | null>();
  const topOf = (thread: T): T => {
    const key = threadKeyOf(thread);
    const known = topByKey.get(key);
    if (known !== undefined) return known ?? thread;
    topByKey.set(key, null);
    const ownerKey = reportOwnerKey(thread);
    const listedOwner = ownerKey === null ? undefined : byKey.get(ownerKey);
    const owner = listedOwner?.foldChildren === false ? undefined : listedOwner;
    const ownerTop = owner === undefined ? undefined : topOf(owner);
    const top =
      ownerTop !== undefined &&
      ownerTop !== thread &&
      input.isOwnerShown(ownerTop) &&
      (input.canNest?.(ownerTop, thread) ?? true)
        ? ownerTop
        : thread;
    topByKey.set(key, top);
    return top;
  };
  const nestedKeys = new Set<string>();
  const childrenByOwnerKey = new Map<string, T[]>();
  for (const thread of threads) {
    const top = topOf(thread);
    if (top === thread) continue;
    const ownerKey = threadKeyOf(top);
    const children = childrenByOwnerKey.get(ownerKey);
    if (children === undefined) childrenByOwnerKey.set(ownerKey, [thread]);
    else children.push(thread);
    if (!input.staysTopLevel(thread)) nestedKeys.add(threadKeyOf(thread));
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
