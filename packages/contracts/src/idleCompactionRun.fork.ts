/**
 * Fork: the message ID prefix of the `/compact` T3 sends on its own, before an idle Claude
 * thread's prompt cache expires or after a turn. Runs keep their message ID, so readers that load
 * no messages (a delegated child's controls read) can still tell these runs apart.
 */
export const IDLE_COMPACTION_MESSAGE_PREFIX = "idle-compact:";

export const isIdleCompactionMessageId = (messageId: string): boolean =>
  messageId.startsWith(IDLE_COMPACTION_MESSAGE_PREFIX);

/** Fork: the `/compact` T3 sends when a turn ends past the thread's auto-compact limit. */
export const TURN_END_COMPACTION_MESSAGE_PREFIX = `${IDLE_COMPACTION_MESSAGE_PREFIX}turn-end:`;

export const isTurnEndCompactionMessageId = (messageId: string): boolean =>
  messageId.startsWith(TURN_END_COMPACTION_MESSAGE_PREFIX);

/**
 * Fork: a run of T3's idle compaction that did not complete never holds a delegated task's report,
 * so result picks pass over it. A completed one stays a candidate: its turn can absorb a native
 * wake and answer it, and when it says nothing the walk back reaches the report before it. An
 * active one counts only at a turn's end, which has just given the report nobody should wait for.
 */
export const isUnfinishedIdleCompactionRun = (run: {
  // Optional because callers' run fixtures are often partial; stored runs always carry it.
  readonly userMessageId?: string | undefined;
  readonly status: string;
}): boolean =>
  run.userMessageId !== undefined &&
  (isTurnEndCompactionMessageId(run.userMessageId)
    ? run.status !== "completed"
    : isIdleCompactionMessageId(run.userMessageId) &&
      ["failed", "interrupted", "cancelled"].includes(run.status));

/** The suffix of the `/compact` that Compact and send queues ahead of a message. */
const PREREQUISITE_COMPACTION_SUFFIX = ":compact";

/** Fork: the message a Compact and send compaction was queued for, also once it stopped waiting. */
export const compactedForMessageId = (compactionMessageId: string): string | undefined =>
  compactionMessageId.endsWith(PREREQUISITE_COMPACTION_SUFFIX)
    ? compactionMessageId.slice(0, -PREREQUISITE_COMPACTION_SUFFIX.length)
    : undefined;
