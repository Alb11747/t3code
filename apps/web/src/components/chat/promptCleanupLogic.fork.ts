import {
  type PromptSnapshot,
  type PromptEdit,
  restorePromptEdit,
  snapshotPrompt,
} from "@t3tools/client-runtime/prompt-assist";
export { cleanupAsText, isSafeCleanup } from "@t3tools/client-runtime/prompt-assist";
import { formatInlineContextReference } from "@t3tools/client-runtime/composer-editor/inline-context-references";
import type { PreviewAnnotationPayload } from "@t3tools/contracts/ipc";
import type { PromptCleanupResult } from "@t3tools/contracts/promptAssist.fork";
import type { PromptRecordText, restorePrompt } from "@t3tools/shared/promptAssist.fork";
import { create } from "zustand";

import {
  previewAnnotationContextId,
  previewAnnotationContextReference,
  reviewCommentContextId,
  reviewCommentContextReference,
} from "../../lib/composerContextRecords";
import { randomUUID } from "../../lib/utils";
import type { ReviewCommentContext } from "../../reviewCommentContext";

export interface CleanupDraft {
  readonly prompt: string;
  readonly reviewComments: ReadonlyArray<ReviewCommentContext>;
  readonly previewAnnotations: ReadonlyArray<PreviewAnnotationPayload>;
}

export type CleanupSnapshot = PromptSnapshot<CleanupDraft>;

function recordText(draft: CleanupDraft): PromptRecordText {
  return new Map<string, { quote?: string; comment?: string }>([
    ...draft.reviewComments.map(
      ({ id, text, diff }) => [reviewCommentContextId(id), { quote: diff, comment: text }] as const,
    ),
    ...draft.previewAnnotations.map(
      ({ id, comment }) => [previewAnnotationContextId(id), { comment }] as const,
    ),
  ]);
}

export const commentsById = (draft: CleanupDraft): Readonly<Record<string, string>> =>
  Object.fromEntries(
    [...recordText(draft)].map(([id, { comment }]) => [id, comment ?? ""] as const),
  );

/** The whole draft with its code readable, for a helper that may rewrite any of it. */
export const snapshotWholeDraft = (draft: CleanupDraft): CleanupSnapshot =>
  snapshotPrompt(draft, recordText(draft), undefined, false);

/** Takes the selected range, or the whole draft when nothing is selected. */
export function snapshotDraft(
  draft: CleanupDraft,
  selection: { readonly start: number; readonly end: number } | undefined,
  protectCode: boolean,
): CleanupSnapshot | null {
  const snapshot = snapshotPrompt(draft, recordText(draft), selection, protectCode);
  return snapshot.masked.text === "" ? null : snapshot;
}

/** Whether the draft still holds the text and comments the run started from. */
export function draftIsUnchanged({ draft }: CleanupSnapshot, current: CleanupDraft): boolean {
  if (current.prompt !== draft.prompt) return false;
  const now = recordText(current);
  return [...recordText(draft)].every(([id, { comment }]) => now.get(id)?.comment === comment);
}

export interface AppliedCleanup extends PromptEdit {
  /**
   * Records with an edited comment, under new ids. The draft keeps its old records until their
   * links go, so undo and redo swap them the way they do for a deleted chip.
   */
  readonly reviewComments: ReadonlyArray<ReviewCommentContext>;
  readonly previewAnnotations: ReadonlyArray<{
    readonly originalId: string;
    readonly annotation: PreviewAnnotationPayload;
  }>;
}

export function applyCleanup(
  snapshot: CleanupSnapshot,
  result: PromptCleanupResult,
): AppliedCleanup {
  const { draft } = snapshot;
  const reviewComments: Array<ReviewCommentContext> = [];
  const previewAnnotations: Array<{ originalId: string; annotation: PreviewAnnotationPayload }> =
    [];
  // The suggestion points at the same new records as the draft.
  const links = new Map<string, string>();
  const editedLink: Parameters<typeof restorePrompt>[3] = ({ contextId, source }, comment) => {
    const known = links.get(contextId);
    if (known !== undefined) return known;
    const id = randomUUID();
    const review = draft.reviewComments.find(
      (entry) => reviewCommentContextId(entry.id) === contextId,
    );
    const annotation = draft.previewAnnotations.find(
      (entry) => previewAnnotationContextId(entry.id) === contextId,
    );
    let link = source;
    if (review) {
      const next = { ...review, id, text: comment };
      reviewComments.push(next);
      link = formatInlineContextReference(reviewCommentContextReference(next));
    } else if (annotation) {
      const next = { ...annotation, id, comment };
      previewAnnotations.push({ originalId: annotation.id, annotation: next });
      link = formatInlineContextReference(previewAnnotationContextReference(next));
    }
    links.set(contextId, link);
    return link;
  };
  return { ...restorePromptEdit(snapshot, result, editedLink), reviewComments, previewAnnotations };
}

export type CleanupRun =
  | { readonly phase: "running"; readonly stop: () => void }
  /** Finished, and waiting for the composer that holds its draft. */
  | {
      readonly phase: "ready";
      readonly snapshot: CleanupSnapshot;
      readonly result: PromptCleanupResult;
    }
  | {
      readonly phase: "applied";
      readonly before: string;
      readonly after: string;
      readonly note: string | null;
      readonly suggestion: AppliedCleanup["suggestion"];
    }
  | { readonly phase: "conflict"; readonly text: string }
  | { readonly phase: "failed"; readonly message: string };

/**
 * Kept outside the composer, so a run outlives a switch to another thread. Keyed by thread id
 * alone, which a draft keeps when it moves to another environment.
 */
export const usePromptCleanupStore = create<{
  readonly runs: Readonly<Record<string, CleanupRun>>;
}>(() => ({ runs: {} }));

export const readCleanupRun = (threadId: string): CleanupRun | undefined =>
  usePromptCleanupStore.getState().runs[threadId];

export function setCleanupRun(threadId: string, run: CleanupRun | null): void {
  usePromptCleanupStore.setState(({ runs }) => {
    const { [threadId]: _previous, ...rest } = runs;
    return { runs: run === null ? rest : { ...rest, [threadId]: run } };
  });
}
