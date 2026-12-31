import { type PromptHelperRun, readWrittenPrompt } from "@t3tools/client-runtime/prompt-helper";
export * from "@t3tools/client-runtime/prompt-helper";
import type { MentionChange } from "@t3tools/shared/promptAssist.fork";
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
  const snapshot = snapshotWholeDraft({ ...draft, prompt: run.prompt });
  const parsed = readWrittenPrompt(reply, run.mark, snapshot.masked);
  return parsed === null
    ? null
    : { ...applyCleanup(snapshot, parsed.result), changes: parsed.changes };
}
