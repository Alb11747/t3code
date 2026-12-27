import type { OrchestrationV2AppThread } from "@t3tools/contracts/orchestrationV2";
import type { ThreadNeedsAttentionInput } from "@t3tools/contracts/threadNeedsAttention.fork";
import * as DateTime from "effect/DateTime";

/**
 * The fields a set or cleared mark changes. The auto-settle choice is never among them, so
 * clearing returns to it. A new mark brings a settled or snoozed thread back; a new reason keeps
 * `at`, the key that makes clients notify once per mark.
 */
export function needsAttentionUpdate(
  thread: OrchestrationV2AppThread,
  input: ThreadNeedsAttentionInput | null | undefined,
  now: DateTime.Utc,
): Partial<OrchestrationV2AppThread> {
  if (input === undefined) return {};
  if (input === null) return { needsAttention: null };
  const { reason, deadline } =
    typeof input === "string" ? { reason: input, deadline: undefined } : input;
  return {
    needsAttention: {
      reason,
      at: thread.needsAttention?.at ?? DateTime.formatIso(now),
      ...(deadline === undefined
        ? {}
        : { deadline: DateTime.formatIso(DateTime.makeUnsafe(deadline)) }),
    },
    ...(thread.settledOverride === "settled"
      ? { settledOverride: null, settledAt: null, unsettledAt: now }
      : {}),
    ...(thread.needsAttention == null && thread.snoozedUntil != null
      ? { snoozedUntil: null, snoozedAt: null, lastSnoozeWakeAt: now }
      : {}),
  };
}

/** Said at the start of a later turn, so the agent clears a mark once it is handled. */
export const needsAttentionNotice = (reason: string, personalReply = false) => {
  const marked = `"${reason}"${reason.endsWith(".") ? "" : "."}`;
  return personalReply
    ? `The user wrote this while the thread is marked as needing them: ${marked} If their message acknowledges or settles that (a plain "ack" or "ok" does), clear the mark in this turn with t3_thread_configure (needsAttention: null), unless they still have to do something.`
    : `This thread is still marked as needing the user: ${marked} If that is handled, clear it with t3_thread_configure (needsAttention: null); otherwise leave it.`;
};
