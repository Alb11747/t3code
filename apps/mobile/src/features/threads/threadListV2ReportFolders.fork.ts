import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import type { ThreadListStatus } from "@t3tools/client-runtime/state/thread-status";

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
export function threadListV2ReportStaysTopLevel(
  thread: Pick<EnvironmentThreadShell, "pinnedAt"> & {
    readonly source?: Pick<EnvironmentThreadShell["source"], "needsAttention">;
  },
  status: ThreadListStatus,
): boolean {
  return (
    thread.pinnedAt != null ||
    thread.source?.needsAttention != null ||
    status === "approval" ||
    status === "input" ||
    status === "request"
  );
}
