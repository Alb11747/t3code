import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";

/** Why a subagent with open work is not working: a usage limit it resumes after, or its queue. */
export type ChildWait =
  | { readonly kind: "limit"; readonly until: string }
  | { readonly kind: "queued" };

type ChildShell = Pick<
  OrchestrationV2ThreadShell,
  | "activeRunId"
  | "activityRunStatus"
  | "archivedAt"
  | "latestRunId"
  | "limitRecovery"
  | "pendingBackgroundTasks"
  | "settledOverride"
  | "status"
>;

/** Whether a subagent has a run or background work of its own; watches and subagents don't count. */
export function childHasOwnWork(
  child: Pick<ChildShell, "activeRunId" | "activityRunStatus" | "pendingBackgroundTasks">,
): boolean {
  return (
    child.activityRunStatus != null ||
    child.activeRunId != null ||
    (child.pendingBackgroundTasks ?? []).some(
      (task) => task.kind !== "monitor" && task.kind !== "subagent",
    )
  );
}

/**
 * What a subagent waits for, or null when it works, starts or has nothing left to do. Its parent's
 * task cannot say: the server keeps it running until the run that resumes after the limit reports.
 */
export function childWait(child: ChildShell | null | undefined): ChildWait | null {
  if (child == null || childHasOwnWork(child)) return null;
  const recovery = child.limitRecovery;
  // A recovery stays on the thread after later runs, and never resumes an archived or settled one.
  if (
    recovery?.autoResume === true &&
    recovery.runId === child.latestRunId &&
    child.archivedAt == null &&
    child.settledOverride !== "settled"
  ) {
    return { kind: "limit", until: recovery.nextCheckAt ?? recovery.resetAt };
  }
  return child.status === "queued" ? { kind: "queued" } : null;
}

/** Only invalidate mobile rows when a child's reason or retry time changes. */
export function childWaitsByThread(
  threads: ReadonlyArray<ChildShell & { readonly id: ThreadId }>,
  previous: ReadonlyMap<ThreadId, ChildWait>,
): ReadonlyMap<ThreadId, ChildWait> {
  const next = new Map<ThreadId, ChildWait>();
  let changed = false;
  for (const thread of threads) {
    const wait = childWait(thread);
    if (wait === null) continue;
    const old = previous.get(thread.id);
    if (
      old?.kind === wait.kind &&
      (old.kind === "queued" || (wait.kind === "limit" && old.until === wait.until))
    ) {
      next.set(thread.id, old);
    } else {
      next.set(thread.id, wait);
      changed = true;
    }
  }
  return !changed && previous.size === next.size ? previous : next;
}
