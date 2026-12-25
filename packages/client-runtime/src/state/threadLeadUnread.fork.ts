/**
 * The run whose end makes a thread unread. A lead is unread for the answer to the user's latest
 * message alone: runs that agents, schedules and wakes start neither raise nor hide it. A lead
 * without that run has no answer to show, so it does not fall back to its latest run.
 */
export function unreadRun<Run, Answer>(thread: {
  readonly lead?: boolean | undefined;
  readonly latestRun: Run;
  readonly latestUserMessageRun?: Answer | undefined;
}): Run | Answer | null {
  return thread.lead === true ? (thread.latestUserMessageRun ?? null) : thread.latestRun;
}
