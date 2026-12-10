import { type ClaudeKeepWarmHold, CommandId, MessageId, RunId, ThreadId } from "@t3tools/contracts";

import { DELEGATED_CODEX_HOLD_PREFIX } from "./CodexHoldNotice.fork.ts";

/**
 * Fork: one id per Claude router wait (run, kind, and account when held), so gaps, re-places and
 * restarts re-derive it and the dispatch dedupes (router rules 3.3). A run that goes stalled, held,
 * then stalled again sends no second stalled notice.
 */
export const HOLD_NOTICE_PREFIX = "message:hold:";

export type ClaudeWaitKind = "stalled" | "held";

export const claudeWaitKind = (hold: ClaudeKeepWarmHold): ClaudeWaitKind =>
  hold.kind === "pin" ? "held" : "stalled";

export const holdNoticePrefix = (childThreadId: ThreadId) =>
  `${HOLD_NOTICE_PREFIX}${encodeURIComponent(childThreadId)}:`;

export function claudeHoldNoticeIds(
  childThreadId: ThreadId,
  runId: RunId,
  hold: ClaudeKeepWarmHold,
) {
  const kind = claudeWaitKind(hold);
  const key = [
    "claude",
    encodeURIComponent(runId),
    kind,
    ...(kind === "held" && hold.account !== undefined ? [encodeURIComponent(hold.account)] : []),
  ].join(":");
  return {
    commandId: CommandId.make(`server:hold:${encodeURIComponent(childThreadId)}:${key}`),
    messageId: MessageId.make(`${holdNoticePrefix(childThreadId)}${key}`),
  };
}

export function parseClaudeHoldNotice(messageId: string) {
  if (!messageId.startsWith(HOLD_NOTICE_PREFIX)) return undefined;
  const [child, source, run, kind, account] = messageId.slice(HOLD_NOTICE_PREFIX.length).split(":");
  if (
    child === undefined ||
    source !== "claude" ||
    run === undefined ||
    (kind !== "stalled" && kind !== "held")
  )
    return undefined;
  return {
    childThreadId: ThreadId.make(decodeURIComponent(child)),
    runId: RunId.make(decodeURIComponent(run)),
    kind: kind as ClaudeWaitKind,
    account: account === undefined ? undefined : decodeURIComponent(account),
  };
}

/** Router work-quota pause notices to a delegated owner, one per paused run. */
export const DELEGATED_ROUTER_PAUSE_PREFIX = "message:delegated-router-quota-pause:";

/**
 * Usage notices sent to a delegated owner as timed FYIs. Unlike other task updates they wait in
 * the inbox, so they must be able to join any turn that starts there, like reporting notices.
 */
export const isDelegatedUsageNoticeId = (messageId: string) =>
  messageId.startsWith(HOLD_NOTICE_PREFIX) ||
  messageId.startsWith(DELEGATED_CODEX_HOLD_PREFIX) ||
  messageId.startsWith(DELEGATED_ROUTER_PAUSE_PREFIX);
