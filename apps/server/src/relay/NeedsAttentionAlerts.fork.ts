import { notifyingNeedsAttention } from "@t3tools/contracts/threadNeedsAttention.fork";
import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";

import type { AgentAwarenessThread } from "../orchestration-v2/ProjectionStore.ts";

/**
 * Keeps a needs-attention mark to one phone alert. The relay alerts on every move into a waiting
 * or completed phase, so a mark must not return after another request took its place, or after a
 * restart, and its run's completion must not follow it.
 */
export function makeNeedsAttentionAlerts(startedAt: number) {
  const marks = new Map<ThreadId, { at: string; announced: boolean; spent: boolean }>();
  const runs = new Map<ThreadId, RunId>();
  return {
    /** The thread to project: without its mark once that mark had its alert. */
    visible: (thread: AgentAwarenessThread): AgentAwarenessThread => {
      const at = notifyingNeedsAttention(thread)?.at;
      if (at === undefined) return thread;
      let mark = marks.get(thread.id);
      if (mark?.at !== at) {
        mark = { at, announced: false, spent: Date.parse(at) < startedAt };
        marks.set(thread.id, mark);
      }
      return mark.spent ? { ...thread, needsAttention: null } : thread;
    },
    /** Records what the projection shows. True when a mark already spoke for this completion. */
    hidesCompletion: (
      threadId: ThreadId,
      thread: AgentAwarenessThread | null,
      phase: string | undefined,
      waitRequestId: string | null,
    ): boolean => {
      if (thread === null) {
        marks.delete(threadId);
        runs.delete(threadId);
        return false;
      }
      const marked = notifyingNeedsAttention(thread) !== null;
      const mark = marks.get(threadId);
      // Also without the mark in view: a queued message hides it until that message is removed.
      if (mark !== undefined) {
        if (waitRequestId === mark.at) mark.announced = true;
        else if (mark.announced) mark.spent = true;
      }
      if (marked && thread.status === "completed" && thread.latestRunId != null) {
        runs.set(threadId, thread.latestRunId);
      }
      if (phase === "completed") {
        return runs.has(threadId) && runs.get(threadId) === thread.latestRunId;
      }
      // Settling hides the completion but unsettling brings it back, so only new activity forgets it.
      if (!marked && phase !== undefined) runs.delete(threadId);
      return false;
    },
  };
}
