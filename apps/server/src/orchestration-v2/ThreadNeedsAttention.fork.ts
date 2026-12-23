import type { OrchestrationV2AppThread } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

/**
 * The fields a set or cleared mark changes. The auto-settle choice is never among them, so
 * clearing returns to it. A new mark brings a settled or snoozed thread back; a new reason keeps
 * `at`, the key that makes clients notify once per mark.
 */
export function needsAttentionUpdate(
  thread: OrchestrationV2AppThread,
  reason: string | null | undefined,
  now: DateTime.Utc,
): Partial<OrchestrationV2AppThread> {
  if (reason === undefined) return {};
  if (reason === null) return { needsAttention: null };
  return {
    needsAttention: { reason, at: thread.needsAttention?.at ?? DateTime.formatIso(now) },
    ...(thread.settledOverride === "settled"
      ? { settledOverride: null, settledAt: null, unsettledAt: now }
      : {}),
    ...(thread.needsAttention == null && thread.snoozedUntil != null
      ? { snoozedUntil: null, snoozedAt: null, lastSnoozeWakeAt: now }
      : {}),
  };
}

/** Said at the start of a later turn, so the agent clears a mark once it is handled. */
export const needsAttentionNotice = (reason: string) =>
  `This thread is still marked as needing the user: "${reason}". If that is handled, clear it with t3_thread_configure (needsAttention: null); otherwise leave it.`;
