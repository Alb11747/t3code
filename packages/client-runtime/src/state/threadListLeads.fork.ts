import { msg, type M } from "gt-i18n";

import type { ThreadListPartition } from "./threadList.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import type {
  ThreadListItem,
  ThreadListPendingTask,
  ThreadListRowItem,
} from "./threadListLayout.ts";
import {
  needsUserDetail,
  placedThreadKeys,
  placeThreadLeads,
  type NeedsUserState,
} from "./threadLeads.fork.ts";
import { hasUnseenCompletion, resolveThreadListRowStatus } from "./threadStatus.ts";

type Thread = EnvironmentThreadShell;
const keyOf = (thread: Thread) => `${thread.environmentId}:${thread.id}`;

export interface ThreadListLeadHeading {
  readonly type: "list-lead-heading";
  readonly key: string;
  readonly section: "needs-you" | "leads" | "threads" | "done";
  readonly count?: number;
  readonly expanded?: boolean;
  readonly unread?: boolean;
}

/** Per list, like the web sidebar. Done starts closed independently for each lead. */
export const initialLeadDisclosure: {
  readonly leadsExpanded: boolean;
  readonly expandedDoneKeys: ReadonlySet<string>;
} = { leadsExpanded: true, expandedDoneKeys: new Set() };

export function toggleLeadHeading(
  state: typeof initialLeadDisclosure,
  heading: ThreadListLeadHeading,
) {
  if (heading.section === "leads") return { ...state, leadsExpanded: !state.leadsExpanded };
  if (heading.section !== "done") return state;
  const expandedDoneKeys = new Set(state.expandedDoneKeys);
  if (!expandedDoneKeys.delete(heading.key)) expandedDoneKeys.add(heading.key);
  return { ...state, expandedDoneKeys };
}

export type ThreadListLeadRow =
  | {
      readonly kind: "needs-you";
      readonly leadTitle: string | undefined;
      readonly secondary: boolean;
    }
  | { readonly kind: "lead"; readonly runningCount: number }
  | { readonly kind: "worker" };

export type ThreadListLeadSections = ReadonlyArray<ThreadListLeadHeading | ThreadListItem>;

export function leadRowsEqual(left?: ThreadListLeadRow, right?: ThreadListLeadRow) {
  if (left?.kind === "lead" && right?.kind === "lead")
    return left.runningCount === right.runningCount;
  if (left?.kind === "needs-you" && right?.kind === "needs-you")
    return left.leadTitle === right.leadTitle && left.secondary === right.secondary;
  return left?.kind === right?.kind;
}

/** The arrangement sheet must not interpret rows taken by Leads or Needs you as settled. */
export function threadArrangementShelves(
  partition: ThreadListPartition<Thread>,
  loaded: readonly Thread[],
  foldWorkers = true,
) {
  const { pinnedThreads, activeThreads, settledThreads, snoozedThreads } = partition;
  const placed = placedThreadKeys({
    open: [...pinnedThreads, ...activeThreads],
    settled: settledThreads,
    loaded,
    foldWorkers,
  });
  return {
    followers: pinnedThreads.filter(
      (thread) => thread.pinnedAt == null && !placed.has(keyOf(thread)),
    ),
    snoozed: snoozedThreads,
    settled: settledThreads.filter((thread) => !placed.has(keyOf(thread))),
  };
}

/** Remove placed threads before working, settled, group and project counts are computed. */
export function placeThreadListLeads(input: {
  readonly pinned: readonly Thread[];
  readonly active: readonly Thread[];
  readonly working: readonly Thread[];
  readonly settled: readonly Thread[];
  readonly loaded: readonly Thread[];
  readonly foldWorkers: boolean;
  readonly expanded: boolean | undefined;
  readonly expandedDoneKeys: ReadonlySet<string> | undefined;
}) {
  const placement =
    input.expanded === undefined
      ? undefined
      : placeThreadLeads({
          open: [...input.pinned, ...input.active, ...input.working],
          settled: input.settled,
          loaded: input.loaded,
          foldWorkers: input.foldWorkers,
        });
  const unplaced = (threads: readonly Thread[]) =>
    placement?.placedKeys.size
      ? threads.filter((thread) => !placement.placedKeys.has(keyOf(thread)))
      : threads;
  return {
    pinned: unplaced(input.pinned),
    active: unplaced(input.active),
    working: unplaced(input.working),
    settled: unplaced(input.settled),
    placement: placement?.placedKeys.size
      ? {
          ...placement,
          expanded: input.expanded === true,
          expandedDoneKeys: input.expandedDoneKeys,
          settled: new Set(input.settled),
          needsOwners: new Set(
            placement.needsYou.flatMap(({ inLeads, thread }) => (inLeads ? [] : [thread])),
          ),
        }
      : undefined,
  };
}

export type ThreadListLeadPlacement = ReturnType<typeof placeThreadListLeads>["placement"];

export function buildLeadSections(
  placement: NonNullable<ThreadListLeadPlacement>,
  selected: string | null,
  expandedOwnerKeys: ReadonlySet<string> | undefined,
  addFolder: (row: ThreadListItem, rows: ThreadListItem[]) => void,
  wokeAt: (thread: Thread) => string | null,
): ThreadListLeadSections {
  const { needsYou, leads, expanded } = placement;
  const sections: (ThreadListItem | ThreadListLeadHeading)[] = [];
  const row = (thread: Thread, leadRow: ThreadListLeadRow): ThreadListItem => ({
    thread,
    leadRow,
    variant: placement.settled.has(thread) ? "slim" : "card",
    pinned: thread.pinnedAt != null,
    snoozed: false,
    wokeAt: wokeAt(thread),
    isLast: false,
    ...(leadRow.kind === "worker" ? { reportChild: true } : {}),
  });
  if (needsYou.length > 0) {
    sections.push({
      type: "list-lead-heading",
      key: "list-needs-you",
      section: "needs-you",
      count: needsYou.length,
    });
    const rows: ThreadListItem[] = [];
    for (const { thread, lead, inLeads } of needsYou) {
      // The normal Leads row gets the shortcut. A row kept only by selection must not
      // steal the shortcut from Needs you when the user opens that thread.
      const secondary =
        inLeads && expanded && (lead === null || expandedOwnerKeys?.has(keyOf(lead)) === true);
      const item = row(thread, { kind: "needs-you", leadTitle: lead?.title, secondary });
      if (inLeads) rows.push(item);
      else addFolder(item, rows);
    }
    sections.push(...rows);
  }
  if (leads.length > 0) {
    sections.push({
      type: "list-lead-heading",
      key: "list-leads",
      section: "leads",
      count: leads.length,
      expanded,
      unread: !expanded && leads.some(({ lead }) => hasUnseenCompletion(lead)),
    });
    for (const { lead, workers, runningCount } of leads) {
      const ownerKey = keyOf(lead);
      const open = expanded && expandedOwnerKeys?.has(ownerKey) === true;
      const kept =
        !open && selected ? workers.find((worker) => keyOf(worker) === selected) : undefined;
      if (!expanded && ownerKey !== selected && !kept) continue;
      sections.push({
        ...row(lead, { kind: "lead", runningCount }),
        ...(expanded && workers.length > 0
          ? {
              reportFolder: { ownerKey, count: workers.length, expanded: open, rollup: null },
            }
          : {}),
      });
      if (!open) {
        if (kept) sections.push(row(kept, { kind: "worker" }));
        continue;
      }
      // Match splitReportFolder on web. A failure folds only after it has been opened.
      const done: Thread[] = [];
      for (const worker of workers) {
        const status = worker.latestRun?.status;
        if (
          (placement.settled.has(worker) || status === "completed" || status === "failed") &&
          keyOf(worker) !== selected &&
          resolveThreadListRowStatus(worker) === "ready"
        ) {
          done.push(worker);
        } else {
          sections.push(row(worker, { kind: "worker" }));
        }
      }
      if (done.length === 0) continue;
      const key = `list-lead-done:${ownerKey}`;
      const doneOpen = placement.expandedDoneKeys?.has(key) === true;
      sections.push({
        type: "list-lead-heading",
        key,
        section: "done",
        count: done.length,
        expanded: doneOpen,
      });
      if (doneOpen) {
        for (const worker of done) sections.push(row(worker, { kind: "worker" }));
      }
    }
  }
  return sections;
}

export function withLeadSections<P extends ThreadListPendingTask>(
  sections: ThreadListLeadSections | undefined,
  toRow: (item: ThreadListItem) => ThreadListRowItem<P>,
  ordinary: ThreadListRowItem<P>[],
): ThreadListRowItem<P>[] {
  if (!sections) return ordinary;
  const rows = sections.map((item) => ("type" in item ? item : toRow(item)));
  if (ordinary.length > 0) {
    rows.push({ type: "list-lead-heading", key: "list-threads", section: "threads" });
  }
  return rows.concat(ordinary);
}

/** Give each thread one jump on its main row, preserving pending tasks in place. */
export function threadListJumpRows<
  T extends ThreadListRowItem | { readonly type: "list-show-more" },
>(items: readonly T[]) {
  const seen = new Set<string>();
  return items.filter((item): item is Extract<T, { type: "list-thread" | "list-pending" }> => {
    if (item.type !== "list-thread") return item.type === "list-pending";
    if (item.item.leadRow?.kind === "needs-you" && item.item.leadRow.secondary) return false;
    const key = keyOf(item.item.thread);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

const HEADINGS = {
  done: msg("Done"),
  "needs-you": msg({ context: "sidebar section" })`Needs you`,
  leads: msg({ context: "sidebar section" })`Leads`,
  threads: msg({ context: "sidebar section" })`Threads`,
};

export const threadListHeadingLabel = (section: ThreadListLeadHeading["section"], resolve: M) =>
  resolve(HEADINGS[section]);

const STATE_LABEL = {
  approval: msg("Waits for your approval"),
  input: msg("Waits for your answer"),
  action: msg("Waits for you to finish a step"),
  request: msg("A guest's message waits for you"),
  marked: msg("Waits for you"),
} satisfies Record<NeedsUserState, string>;

export function threadListNeedsUser(thread: Thread, resolve: M) {
  const { state, reason, deadline } = needsUserDetail(thread);
  return { reason: reason ?? resolve(STATE_LABEL[state]), deadline };
}

export function threadListLeadMenu(thread: Thread, resolve: M) {
  if (thread.lineage.relationshipToParent === "subagent" || thread.lineage.sideChat === true)
    return [];
  return [
    {
      id: "lead",
      title: thread.lead === true ? resolve(msg("Unmark as lead")) : resolve(msg("Mark as lead")),
      image: "flag",
    },
  ] as const;
}

export function threadListLeadChange(thread: Thread) {
  return {
    environmentId: thread.environmentId,
    input: { threadId: thread.id, lead: thread.lead !== true },
  };
}
