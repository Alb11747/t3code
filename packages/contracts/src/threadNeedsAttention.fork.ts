import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import { IsoDateTime, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const ThreadNeedsAttentionReason = TrimmedNonEmptyString.check(Schema.isMaxLength(300));

/** Holds a thread open for the user. `at` is when it was set; a new reason keeps it. */
export const ThreadNeedsAttention = Schema.Struct({
  reason: Schema.String,
  at: IsoDateTime,
  /** When the user must have responded. It only changes what rows show. */
  deadline: Schema.optional(IsoDateTime),
});
export type ThreadNeedsAttention = typeof ThreadNeedsAttention.Type;

const NeedsAttentionDeadline = Schema.String.check(
  Schema.makeFilter(
    (value) =>
      (/T.*(Z|[+-]\d{2}:?\d{2})$/i.test(value) && !Number.isNaN(Date.parse(value))) ||
      "Expected an ISO time with an offset, such as 2026-12-25T17:00:00-05:00",
  ),
);

/** How a mark is set: a plain reason has no deadline, so it also clears an earlier one. */
export const ThreadNeedsAttentionInput = Schema.Union([
  ThreadNeedsAttentionReason,
  Schema.Struct({ reason: ThreadNeedsAttentionReason, deadline: NeedsAttentionDeadline }),
]);
export type ThreadNeedsAttentionInput = typeof ThreadNeedsAttentionInput.Type;

export const McpNeedsAttention = Schema.optional(
  Schema.NullOr(ThreadNeedsAttentionInput).annotate({
    description:
      "Keeps the thread open and shows Needs you in the sidebar until cleared. Pass a short reason when the user must act or decide now (work waits on them, or a deadline is about two days away), not for later reminders; it notifies them once. If they must act by a set time, pass `{reason, deadline}` (ISO time with offset) and the row shows the time left; a plain reason drops the deadline. null clears it: do that as soon as it is handled. Settling the thread or changing `autoSettle` clears it too. Setting or clearing it never changes the auto-settle choice. For a question, use the question tool instead. A subagent's mark notifies nobody: report to the parent.",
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
