import {
  claudeWaitOf,
  type ClaudeKeepWarmHold,
  type ClaudeWaitKind,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import { CommandId, MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";

import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";

import { DELEGATED_CODEX_HOLD_PREFIX } from "./CodexHoldNotice.fork.ts";

/**
 * Fork: Claude router wait notice ids name the run, a generation, the kind and (held) the account,
 * so gaps, re-places and restarts re-derive an id and the dispatch dedupes (router rule wait-reports). A
 * kind or account change, or the same wait after its notice was dropped unread, takes a new one.
 */
const HOLD_NOTICE_PREFIX = "message:hold:";

const claudeWaitKind = (hold: ClaudeKeepWarmHold): ClaudeWaitKind => claudeWaitOf(hold).kind;

export const holdNoticePrefix = (childThreadId: ThreadId) =>
  `${HOLD_NOTICE_PREFIX}${encodeURIComponent(childThreadId)}:`;

/** Every wait notice of one run, whatever its kind, account or generation. */
export const claudeRunHoldNoticePrefix = (childThreadId: ThreadId, runId: RunId) =>
  `${holdNoticePrefix(childThreadId)}claude:${encodeURIComponent(runId)}:`;

/**
 * Generation 1 is a run's first notice; each later report (a kind or account change, or the
 * same wait again after its earlier notice was dropped unread) takes the next one.
 */
export function claudeHoldNoticeIds(
  childThreadId: ThreadId,
  runId: RunId,
  hold: ClaudeKeepWarmHold,
  generation = 1,
) {
  const kind = claudeWaitKind(hold);
  const key = [
    "claude",
    encodeURIComponent(runId),
    String(generation),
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
  const [child, source, run, generation, kind, account] = messageId
    .slice(HOLD_NOTICE_PREFIX.length)
    .split(":");
  const gen = Number(generation);
  if (
    child === undefined ||
    source !== "claude" ||
    run === undefined ||
    !Number.isSafeInteger(gen) ||
    gen < 1 ||
    (kind !== "stalled" && kind !== "held")
  )
    return undefined;
  return {
    childThreadId: ThreadId.make(decodeURIComponent(child)),
    runId: RunId.make(decodeURIComponent(run)),
    generation: gen,
    kind: kind as ClaudeWaitKind,
    account: account === undefined ? undefined : decodeURIComponent(account),
  };
}

/** Whether a sent notice names the same wait: run, kind and, when held, account. */
export const sameClaudeWait = (
  notice: NonNullable<ReturnType<typeof parseClaudeHoldNotice>>,
  hold: ClaudeKeepWarmHold,
) =>
  notice.kind === claudeWaitKind(hold) &&
  (notice.kind === "stalled" || notice.account === hold.account);

/** Active waits use the deadline as a minimum delay, even on an unrelated prompt. */
export const waitNoticeTooEarly = (run: OrchestrationV2Run, now: DateTime.Utc) =>
  run.inboxFlushAt !== undefined &&
  DateTime.isGreaterThan(run.inboxFlushAt, now) &&
  (run.userMessageId.startsWith(HOLD_NOTICE_PREFIX) ||
    run.userMessageId.startsWith(DELEGATED_CODEX_HOLD_PREFIX) ||
    /^message:report-to:[^:]+:hold:codex:/.test(run.userMessageId));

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
