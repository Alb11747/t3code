import { collectComposerPromptInlineTokens } from "./composerEditor/mentions.ts";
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

export interface PromptSnapshot<
  Draft extends { readonly prompt: string } = { readonly prompt: string },
> {
  readonly draft: Draft;
  readonly masked: MaskedPrompt;
  readonly protectCode: boolean;
}

/** A cleanup covers the selected range, widened to whole objects, or the whole draft. */
export function snapshotPrompt<Draft extends { readonly prompt: string }>(
  draft: Draft,
  records: PromptRecordText,
  selection: { readonly start: number; readonly end: number } | undefined,
  protectCode: boolean,
): PromptSnapshot<Draft> {
  const { prompt } = draft;
  const selected = selection && prompt.slice(selection.start, selection.end).trim() !== "";
  const masked = maskPrompt(prompt, {
    records,
    protectCode,
    ...(selected ? { range: selection } : {}),
  });
  return { draft, masked, protectCode };
}

/** The safe pass may not add, drop or move a protected object. */
export const isSafeCleanup = (snapshot: PromptSnapshot, result: PromptCleanupResult) =>
  keepsEveryObject(snapshot.masked, result.text);

/** The model's text with the objects back, in place of the range the run covered. */
function restoreDraft(
  { draft, masked, protectCode }: PromptSnapshot,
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
export const cleanupAsText = (snapshot: PromptSnapshot, result: PromptCleanupResult): string =>
  restoreDraft(snapshot, result.text, result.comments, ({ source }) => source);

export interface PromptEdit {
  readonly text: string;
  readonly note: string | null;
  readonly suggestion: {
    readonly text: string;
    readonly changes: ReadonlyArray<MentionChange>;
  } | null;
}

export function restorePromptEdit(
  snapshot: PromptSnapshot,
  result: PromptCleanupResult,
  editedLink: Parameters<typeof restorePrompt>[3],
): PromptEdit {
  const { masked } = snapshot;
  const { note, suggestion } = result;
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
  };
}
