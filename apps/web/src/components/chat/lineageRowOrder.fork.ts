import { childWait } from "@t3tools/client-runtime/state/childWait";
import {
  isParentThreadRelationship,
  type ThreadRelationshipGraph,
  type ThreadRelationshipWalkRow,
} from "@t3tools/client-runtime/state/thread-relationships";
import type { NodeId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Subagent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";

// Resolve the same tasks for graph edges and timers. A late delivery can leave an older
// task running in the parent even after a later turn on that child has finished.
export function reconcileLocalLineageTasks(
  tasks: readonly OrchestrationV2Subagent[],
  childShell: (id: ThreadId) => OrchestrationV2ThreadShell | undefined,
): readonly OrchestrationV2Subagent[] {
  const completed = new Map<ThreadId, number>();
  for (const task of tasks) {
    if (
      task.origin === "app_owned" &&
      task.childThreadId !== null &&
      !task.workflow &&
      task.status === "completed" &&
      task.startedAt
    ) {
      const start = DateTime.toEpochMillis(task.startedAt);
      completed.set(
        task.childThreadId,
        Math.max(start, completed.get(task.childThreadId) ?? -Infinity),
      );
    }
  }
  return tasks.flatMap((task) => {
    const id = task.childThreadId;
    if (
      id === null ||
      task.origin !== "app_owned" ||
      task.workflow ||
      task.status !== "running" ||
      !task.startedAt
    )
      return [task];
    const start = DateTime.toEpochMillis(task.startedAt);
    if ((completed.get(id) ?? -Infinity) > start) return [];
    const shell = childShell(id);
    if (
      !shell?.latestRunCompletedAt ||
      // Its failed run resumes after the limit, so the task is still open.
      childWait(shell)?.kind === "limit" ||
      shell.activeRunId != null ||
      shell.activityRunStatus != null ||
      shell.keepWarmStalled ||
      shell.codexUsageHold ||
      shell.pendingBackgroundTasks?.length ||
      shell.runningSubagentCount ||
      shell.pendingRuntimeRequest ||
      shell.handoffBlocked ||
      (shell.status !== "completed" &&
        shell.status !== "failed" &&
        shell.status !== "interrupted" &&
        shell.status !== "cancelled") ||
      DateTime.toEpochMillis(shell.latestRunCompletedAt) < start
    )
      return [task];
    return [
      {
        ...task,
        status: shell.status,
        startedAt: shell.latestRunStartedAt ?? task.startedAt,
        completedAt: shell.latestRunCompletedAt,
        updatedAt: shell.latestRunCompletedAt,
      },
    ];
  });
}

// A completed follow-up supersedes stale running rows on the same linked thread.
// Filter before ranking so a later queued follow-up can still surface, while a
// running task after the cutoff keeps precedence over a pending one.
export function currentLinkedTasks<T extends OrchestrationV2Subagent>(
  tasks: readonly T[],
  reopened: ReadonlySet<NodeId>,
  keyOf: (task: T) => string,
): readonly T[] {
  const completed = new Map<string, number>();
  for (const task of tasks) {
    if (task.status !== "completed" || !task.startedAt || reopened.has(task.id)) continue;
    const key = keyOf(task);
    const start = DateTime.toEpochMillis(task.startedAt);
    if (start > (completed.get(key) ?? -Infinity)) completed.set(key, start);
  }
  return tasks.filter((task) => {
    if (reopened.has(task.id) || !task.startedAt) return true;
    const cutoff = completed.get(keyOf(task));
    return cutoff === undefined || DateTime.toEpochMillis(task.startedAt) >= cutoff;
  });
}

export interface LineageSortableRemoteRow {
  readonly remote: Pick<
    OrchestrationV2Subagent,
    "status" | "startedAt" | "completedAt" | "updatedAt"
  >;
}

export type LineageSortableRow = ThreadRelationshipWalkRow | LineageSortableRemoteRow;

export interface LineageSubagentTiming {
  readonly startedAt?: DateTime.Utc | string | null | undefined;
  readonly completedAt?: DateTime.Utc | string | null | undefined;
  readonly updatedAt?: DateTime.Utc | string | null | undefined;
}

function toEpochMillis(value: DateTime.Utc | string | null | undefined): number | null {
  if (value == null) return null;
  if (typeof value === "string") {
    const parsed = Date.parse(value);
    return Number.isFinite(parsed) ? parsed : null;
  }
  if (DateTime.isDateTime(value)) {
    const millis = DateTime.toEpochMillis(value);
    return Number.isFinite(millis) ? millis : null;
  }
  return null;
}

function statusRank(status: string | null | undefined): number {
  if (status === "running") return 0;
  if (
    status === "stalled" ||
    status === "limited" ||
    status === "waiting" ||
    status === "pending" ||
    status === "queued"
  )
    return 1;
  return 2;
}

function rowTimestampMillis(
  row: LineageSortableRow,
  graph: ThreadRelationshipGraph,
  subagentsByThreadId: ReadonlyMap<ThreadId, LineageSubagentTiming>,
): number | null {
  if ("remote" in row) {
    const { remote } = row;
    return remote.status === "running"
      ? (toEpochMillis(remote.startedAt) ?? toEpochMillis(remote.updatedAt))
      : (toEpochMillis(remote.completedAt) ??
          toEpochMillis(remote.startedAt) ??
          toEpochMillis(remote.updatedAt));
  }
  const thread = graph.nodes.get(row.threadId)?.thread;
  const subagent = subagentsByThreadId.get(row.threadId);
  if (row.edge.status === "running") {
    return (
      toEpochMillis(thread?.activityRunStartedAt) ??
      toEpochMillis(thread?.latestRunStartedAt) ??
      toEpochMillis(subagent?.startedAt) ??
      toEpochMillis(thread?.updatedAt) ??
      toEpochMillis(thread?.createdAt) ??
      toEpochMillis(subagent?.updatedAt)
    );
  }
  return (
    toEpochMillis(thread?.latestRunCompletedAt) ??
    toEpochMillis(thread?.latestRunStartedAt) ??
    toEpochMillis(subagent?.completedAt) ??
    toEpochMillis(subagent?.startedAt) ??
    toEpochMillis(thread?.updatedAt) ??
    toEpochMillis(thread?.createdAt) ??
    toEpochMillis(subagent?.updatedAt)
  );
}

/**
 * Fork: inside each Lineage section, keep pinned parent/merge rows first,
 * then float running rows (followed by other active rows) above finished rows,
 * sorted newest-first by activity time within each tier.
 */
export function sortLineageSectionRows<Row extends LineageSortableRow>(input: {
  readonly rows: ReadonlyArray<Row>;
  readonly graph: ThreadRelationshipGraph;
  readonly subagentsByThreadId: ReadonlyMap<ThreadId, LineageSubagentTiming>;
  readonly currentThreadId?: ThreadId;
  readonly mergeTargetThreadId?: ThreadId | null;
}): ReadonlyArray<Row> {
  const pinRank = (row: Row): number => {
    if ("remote" in row || input.currentThreadId === undefined) return 2;
    if (isParentThreadRelationship(row.edge, input.currentThreadId)) return 0;
    if (row.edge.kind !== "report" && row.threadId === input.mergeTargetThreadId) return 1;
    return 2;
  };

  return [...input.rows].sort((left, right) => {
    const pinDelta = pinRank(left) - pinRank(right);
    if (pinDelta !== 0) return pinDelta;

    const leftStatus = "remote" in left ? left.remote.status : left.edge.status;
    const rightStatus = "remote" in right ? right.remote.status : right.edge.status;
    const statusDelta = statusRank(leftStatus) - statusRank(rightStatus);
    if (statusDelta !== 0) return statusDelta;

    const leftTime = rowTimestampMillis(left, input.graph, input.subagentsByThreadId);
    const rightTime = rowTimestampMillis(right, input.graph, input.subagentsByThreadId);
    if (leftTime !== rightTime) {
      if (leftTime === null) return 1;
      if (rightTime === null) return -1;
      return rightTime - leftTime;
    }
    return 0;
  });
}
