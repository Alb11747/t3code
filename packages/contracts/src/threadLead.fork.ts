import type * as DateTime from "effect/DateTime";

/**
 * The completion Mark unread rewinds the visit to, on the server and in the optimistic client
 * update: a lead's answer to the user, not a later run an agent started. Null offers nothing.
 */
export const markUnreadCompletedAt = (thread: {
  readonly lead?: boolean | undefined;
  readonly latestUserMessageRun?: { readonly completedAt: DateTime.Utc | null } | undefined;
  readonly latestRunCompletedAt?: DateTime.Utc | null | undefined;
}): DateTime.Utc | null =>
  (thread.lead === true ? thread.latestUserMessageRun?.completedAt : thread.latestRunCompletedAt) ??
  null;
