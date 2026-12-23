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
      "Keeps the thread open and shows Needs you in the sidebar until cleared. Pass a short reason when the user must do or decide something after this turn; it notifies them once. null clears it: do that as soon as it is handled. Settling the thread or changing `autoSettle` clears it too. The auto-settle choice stays as it was.",
  }),
);

/**
 * The mark while it speaks for the latest run, for notifications: it replaces that run's
 * completion notice. A failed run, or one requested after the mark, reports its own end.
 */
export const notifyingNeedsAttention = (thread: {
  readonly needsAttention?: ThreadNeedsAttention | null | undefined;
  readonly latestRunRequestedAt?: DateTime.Utc | null | undefined;
  readonly status?: string | undefined;
}): ThreadNeedsAttention | null => {
  const mark = thread.needsAttention;
  if (mark == null || thread.status === "failed") return null;
  const requestedAt = thread.latestRunRequestedAt;
  return requestedAt == null || Date.parse(mark.at) >= DateTime.toEpochMillis(requestedAt)
    ? mark
    : null;
};
