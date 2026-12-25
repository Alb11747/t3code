import type { ThreadStructure } from "@t3tools/client-runtime/state/shell";
import type { EnvironmentId, MessageId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  linkMentionedFiles,
  type MentionChange,
  mentionChanges,
  parsePromptReply,
} from "@t3tools/shared/promptAssist.fork";
import * as DateTime from "effect/DateTime";
import { create } from "zustand";
import { createJSONStorage, persist } from "zustand/middleware";

import { resolveStorage } from "../../lib/storage";
import {
  type AppliedCleanup,
  applyCleanup,
  type CleanupDraft,
  commentsById,
  snapshotWholeDraft,
} from "./promptCleanupLogic.fork";

/** One use of Help me write. Its progress and result are read from the helper thread itself. */
export interface PromptHelperRun {
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
  readonly helperThreadId: ThreadId;
  /** The message this run waits for an answer to. */
  readonly messageId: MessageId;
  readonly mark: string;
  /** The draft it started from, by which an edited or sent draft is recognized. */
  readonly prompt: string;
  readonly comments: Readonly<Record<string, string>>;
  readonly outcome:
    | null
    | {
        readonly phase: "applied";
        /** Null once its status line was dismissed. */
        readonly after: string | null;
        readonly changes: ReadonlyArray<MentionChange>;
      }
    | { readonly phase: "failed"; readonly message: string }
    /** The draft was sent or emptied. */
    | { readonly phase: "closed" };
  /** Set until the draft has a thread on the server, which then owns the helper. */
  readonly forDraft: boolean;
  /** The helper was already asked again for a reply the app can read. */
  readonly retried?: boolean;
  /** The helper has written this draft before, so using it again refines. */
  readonly wrote: boolean;
}

/** Saved on this device, so a reload picks the helper up again. Keyed by the draft's thread id. */
export const usePromptHelperStore = create<{
  readonly runs: Readonly<Record<string, PromptHelperRun>>;
}>()(
  persist(() => ({ runs: {} }), {
    name: "t3code:prompt-helpers:v1",
    storage: createJSONStorage(() =>
      resolveStorage(typeof window !== "undefined" ? window.localStorage : undefined),
    ),
  }),
);

export const readPromptHelperRun = (threadId: string): PromptHelperRun | undefined =>
  usePromptHelperStore.getState().runs[threadId];

export function setPromptHelperRun(threadId: string, run: PromptHelperRun | null): void {
  usePromptHelperStore.setState(({ runs }) => {
    const { [threadId]: _previous, ...rest } = runs;
    return { runs: run === null ? rest : { ...rest, [threadId]: run } };
  });
}

/** The helper still at work for a thread's draft, or null. */
export function workingHelperRef(
  run: PromptHelperRun | undefined,
  environmentId: EnvironmentId,
): ScopedThreadRef | null {
  return run?.outcome === null && run.environmentId === environmentId
    ? { environmentId, threadId: run.helperThreadId }
    : null;
}

export type PromptHelperReply =
  | { readonly state: "working" }
  | { readonly state: "stopped" }
  | { readonly state: "failed"; readonly message: string | null }
  | { readonly state: "done"; readonly itemId: string };

type HelperThread = Pick<ThreadStructure, "runs" | "turnItems" | "runtimeRequests">;

/** The server run that works on a message. After a restart, that is a later one. */
const helperServerRun = ({ runs }: Pick<HelperThread, "runs">, messageId: MessageId) =>
  runs.some((entry) => entry.userMessageId === messageId) ? runs.at(-1) : undefined;

/** Whether a restart cut the helper off at a question, which the server keeps open. */
export function waitsAfterRestart(
  helper: Pick<HelperThread, "runs" | "runtimeRequests">,
  messageId: MessageId,
): boolean {
  const run = helperServerRun(helper, messageId);
  const endedAt = run?.completedAt;
  return (
    run?.status === "cancelled" &&
    helper.runtimeRequests.some(
      (request) =>
        request.kind === "user_input" &&
        (request.status === "pending" ||
          // Answered since: the run that reads the answer is about to start.
          (request.answers !== undefined &&
            request.resolvedAt !== null &&
            endedAt != null &&
            DateTime.isGreaterThan(request.resolvedAt, endedAt))),
    )
  );
}

/** What came of the run's message, from the helper's own thread. */
export function promptHelperReply(
  helper: HelperThread | null,
  messageId: MessageId,
): PromptHelperReply {
  const run = helper === null ? undefined : helperServerRun(helper, messageId);
  if (helper === null || run === undefined || waitsAfterRestart(helper, messageId)) {
    return { state: "working" };
  }
  const last = <Type extends "assistant_message" | "error">(type: Type) =>
    helper.turnItems.findLast((item) => item.runId === run.id && item.type === type);
  switch (run.status) {
    case "completed": {
      const item = last("assistant_message");
      return item?.type === "assistant_message"
        ? { state: "done", itemId: item.id }
        : { state: "failed", message: null };
    }
    case "failed": {
      const item = last("error");
      return { state: "failed", message: item?.type === "error" ? item.failure.message : null };
    }
    case "interrupted":
    case "cancelled":
    case "rolled_back":
      return { state: "stopped" };
    default:
      return { state: "working" };
  }
}

export const startedFrom = (run: PromptHelperRun, draft: CleanupDraft): boolean => {
  const now = commentsById(draft);
  return (
    draft.prompt === run.prompt &&
    Object.entries(run.comments).every(([id, comment]) => now[id] === comment)
  );
};

/** The finished message with the draft's objects back, or null when the reply holds none. */
export function writtenPrompt(
  run: PromptHelperRun,
  reply: string,
  draft: CleanupDraft,
): (AppliedCleanup & { readonly changes: ReadonlyArray<MentionChange> }) | null {
  const parsed = parsePromptReply(reply, run.mark);
  if (parsed === null) return null;
  const snapshot = snapshotWholeDraft({ ...draft, prompt: run.prompt });
  const { masked } = snapshot;
  return {
    ...applyCleanup(snapshot, {
      text: linkMentionedFiles(parsed.draft, masked.text),
      comments: parsed.comments,
      note: null,
      suggestion: null,
      missingFiles: [],
    }),
    changes: mentionChanges(masked, parsed.draft, []),
  };
}

export type QuestionAsker = "main" | "helper";

/**
 * Whose question the composer shows. The main agent goes first, but a card that is already open
 * stays, so an answer in progress never lands on another question.
 */
export function chooseAsker(
  asking: { readonly main: boolean; readonly helper: boolean },
  shown: QuestionAsker | null,
): QuestionAsker | null {
  if (asking.main && asking.helper) return shown ?? "main";
  return asking.main ? "main" : asking.helper ? "helper" : null;
}
