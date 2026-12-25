import { collectComposerPromptInlineTokens } from "@t3tools/client-runtime/composer-editor/mentions";
import { formatInlineContextReference } from "@t3tools/client-runtime/composer-editor/inline-context-references";
import type { PreviewAnnotationPayload } from "@t3tools/contracts/ipc";
import type { PromptCleanupResult } from "@t3tools/contracts/promptAssist.fork";
import { restoreTrailingTokenSpace } from "@t3tools/shared/composerInlineTokens";
import {
  keepsCode,
  keepsEveryObject,
  linkMentionedFiles,
  type MaskedPrompt,
  maskPrompt,
  type MentionChange,
  mentionChanges,
  namePromptObjects,
  type PromptRecordText,
  restorePrompt,
} from "@t3tools/shared/promptAssist.fork";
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

/** The draft a run started from, with the part it covers. */
export interface CleanupSnapshot {
  readonly draft: CleanupDraft;
  readonly masked: MaskedPrompt;
  readonly protectCode: boolean;
}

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
export const snapshotWholeDraft = (draft: CleanupDraft): CleanupSnapshot => ({
  draft,
  masked: maskPrompt(draft.prompt, { records: recordText(draft), protectCode: false }),
  protectCode: false,
});

/** Takes the selected range, or the whole draft when nothing is selected. */
export function snapshotDraft(
  draft: CleanupDraft,
  selection: { readonly start: number; readonly end: number } | undefined,
  protectCode: boolean,
): CleanupSnapshot | null {
  const { prompt } = draft;
  const selected = selection && prompt.slice(selection.start, selection.end).trim() !== "";
  const masked = maskPrompt(prompt, {
    records: recordText(draft),
    protectCode,
    ...(selected ? { range: selection } : {}),
  });
  return masked.text === "" ? null : { draft, masked, protectCode };
}

/** Whether the draft still holds the text and comments the run started from. */
export function draftIsUnchanged({ draft }: CleanupSnapshot, current: CleanupDraft): boolean {
  if (current.prompt !== draft.prompt) return false;
  const now = recordText(current);
  return [...recordText(draft)].every(([id, { comment }]) => now.get(id)?.comment === comment);
}

/** The safe pass may not add, drop or move a protected object. */
export const isSafeCleanup = (snapshot: CleanupSnapshot, result: PromptCleanupResult) =>
  keepsEveryObject(snapshot.masked, result.text);

/** The model's text with the objects back, in place of the range the run covered. */
function restoreDraft(
  { draft, masked, protectCode }: CleanupSnapshot,
  text: string,
  comments: PromptCleanupResult["comments"],
  contextSource: Parameters<typeof restorePrompt>[3],
): string {
  const safe = comments.filter(({ n, text: comment }) => {
    const before = masked.objects.find((object) => object.n === n)?.comment;
    return before !== undefined && (!protectCode || keepsCode(before, comment));
  });
  return restoreTrailingTokenSpace(
    draft.prompt.slice(0, masked.start) +
      restorePrompt(masked, text.trim(), safe, contextSource) +
      draft.prompt.slice(masked.end),
    collectComposerPromptInlineTokens,
  );
}

/** For copying: records keep their own comments, because an edited one exists only once applied. */
export const cleanupAsText = (snapshot: CleanupSnapshot, result: PromptCleanupResult): string =>
  restoreDraft(snapshot, result.text, result.comments, ({ source }) => source);

export interface AppliedCleanup {
  readonly text: string;
  readonly note: string | null;
  readonly suggestion: {
    readonly text: string;
    readonly changes: ReadonlyArray<MentionChange>;
  } | null;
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
  const { draft, masked } = snapshot;
  const { note, suggestion } = result;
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
  const restore = (text: string) => restoreDraft(snapshot, text, result.comments, editedLink);
  return {
    text: restore(result.text),
    note: note === null ? null : namePromptObjects(masked, note),
    suggestion:
      suggestion === null
        ? null
        : {
            text: restore(linkMentionedFiles(suggestion, masked.text)),
            changes: mentionChanges(masked, suggestion, result.missingFiles),
          },
    reviewComments,
    previewAnnotations,
  };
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
