/**
 * Fork: the message ID prefix of the `/compact` T3 sends before an idle Claude thread's prompt
 * cache expires. Runs keep their message ID, so readers that load no messages (a delegated child's
 * controls read) can still tell these runs apart.
 */
export const IDLE_COMPACTION_MESSAGE_PREFIX = "idle-compact:";

export const isIdleCompactionMessageId = (messageId: string): boolean =>
  messageId.startsWith(IDLE_COMPACTION_MESSAGE_PREFIX);

/**
 * Fork: a run of T3's idle compaction that did not complete never holds a delegated task's report,
 * so result picks pass over it. A completed one stays a candidate: its turn can absorb a native
 * wake and answer it, and when it says nothing the walk back reaches the report before it.
 */
export const isUnfinishedIdleCompactionRun = (run: {
  // Optional because callers' run fixtures are often partial; stored runs always carry it.
  readonly userMessageId?: string | undefined;
  readonly status: string;
}): boolean =>
  ["failed", "interrupted", "cancelled"].includes(run.status) &&
  run.userMessageId !== undefined &&
  isIdleCompactionMessageId(run.userMessageId);
