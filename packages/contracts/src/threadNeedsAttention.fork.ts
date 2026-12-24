import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import { IsoDateTime, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const ThreadNeedsAttentionReason = TrimmedNonEmptyString.check(Schema.isMaxLength(300));

/** Holds a thread open for the user. `at` is when it was set; a new reason keeps it. */
export const ThreadNeedsAttention = Schema.Struct({
  reason: Schema.String,
  at: IsoDateTime,
});
export type ThreadNeedsAttention = typeof ThreadNeedsAttention.Type;

export const McpNeedsAttention = Schema.optional(
  Schema.NullOr(ThreadNeedsAttentionReason).annotate({
    description:
      "Keeps the thread open and shows Needs you in the sidebar until cleared. Pass a short reason when the user must act or decide now (work waits on them, or a deadline is about two days away), not for later reminders; it notifies them once. null clears it: do that as soon as it is handled. Settling the thread or changing `autoSettle` clears it too. Setting or clearing it never changes the auto-settle choice. For a question, use the question tool instead. A subagent's mark notifies nobody: report to the parent.",
  }),
).annotateKey({ advertiseNull: true });

/**
 * The mark while it speaks for the latest run, for notifications: it replaces that run's
 * completion notice. A failed run, or one started after the mark, reports its own end.
 * The start counts, because a message can be queued before the mark and run after it. Until it
 * starts its request counts, so a message sent after the mark never brings an old mark back.
 */
export const notifyingNeedsAttention = (thread: {
  readonly needsAttention?: ThreadNeedsAttention | null | undefined;
  readonly latestRunRequestedAt?: DateTime.Utc | null | undefined;
  readonly latestRunStartedAt?: DateTime.Utc | null | undefined;
  readonly status?: string | undefined;
}): ThreadNeedsAttention | null => {
  const mark = thread.needsAttention;
  if (mark == null || thread.status === "failed") return null;
  const runAt = thread.latestRunStartedAt ?? thread.latestRunRequestedAt;
  return runAt == null || Date.parse(mark.at) >= DateTime.toEpochMillis(runAt) ? mark : null;
};
