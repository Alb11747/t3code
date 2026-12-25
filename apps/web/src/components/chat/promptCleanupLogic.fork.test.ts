import type { PreviewAnnotationPayload } from "@t3tools/contracts/ipc";
import type { PromptCleanupResult } from "@t3tools/contracts/promptAssist.fork";
import { describe, expect, it } from "vite-plus/test";

import type { ReviewCommentContext } from "../../reviewCommentContext";
import {
  applyCleanup,
  type CleanupDraft,
  cleanupAsText,
  draftIsUnchanged,
  isSafeCleanup,
  snapshotDraft,
} from "./promptCleanupLogic.fork";

const review: ReviewCommentContext = {
  id: "rc1",
  sectionId: "file:src/a.ts",
  sectionTitle: "File comment",
  filePath: "src/a.ts",
  startIndex: 0,
  endIndex: 1,
  rangeLabel: "L1 to L2",
  text: "wierd nmae",
  diff: "+const teh = 1",
};
const annotation: PreviewAnnotationPayload = {
  id: "an1",
  pageUrl: "http://localhost/",
  pageTitle: null,
  comment: "to smal",
  elements: [],
  regions: [],
  strokes: [],
  styleChanges: [],
  screenshot: null,
  createdAt: "2026-12-23T00:00:00.000Z",
};
const reviewLink = "[a.ts L1 to L2](t3-context://v1/review-comment/review-comment_rc1)";
const annotationLink = "[to smal](t3-context://v1/preview-annotation/preview-annotation_an1)";
const draft = (prompt: string): CleanupDraft => ({
  prompt,
  reviewComments: [review],
  previewAnnotations: [annotation],
});
const result = (patch: Partial<PromptCleanupResult>): PromptCleanupResult => ({
  text: "",
  comments: [],
  note: null,
  suggestion: null,
  missingFiles: [],
  ...patch,
});

describe("applyCleanup", () => {
  it("edits comments in new records, and leaves the old ones for undo", () => {
    const snapshot = snapshotDraft(
      draft(`se ${reviewLink} adn ${annotationLink} `),
      undefined,
      true,
    )!;
    const reply = result({
      text: "See ⟦1⟧ and ⟦2⟧",
      comments: [
        { n: 1, text: "Weird name" },
        { n: 2, text: "Too small" },
      ],
      note: "Is ⟦1⟧ right?",
      suggestion: "See ⟦1⟧",
    });
    const applied = applyCleanup(snapshot, reply);
    const [comment] = applied.reviewComments;
    const [edited] = applied.previewAnnotations;
    expect(comment).toEqual({ ...review, id: comment!.id, text: "Weird name" });
    expect(edited).toEqual({
      originalId: "an1",
      annotation: { ...annotation, id: edited!.annotation.id, comment: "Too small" },
    });
    const newReviewLink = reviewLink.replace("rc1", comment!.id);
    expect(applied.text).toBe(
      `See ${newReviewLink} and [Too small](t3-context://v1/preview-annotation/preview-annotation_${edited!.annotation.id}) `,
    );
    // The suggestion points at the same new records.
    expect(applied.suggestion?.text).toBe(`See ${newReviewLink} `);
    expect(applied.note).toBe("Is a.ts L1 to L2 right?");
    // Text for the clipboard has to name records that exist.
    expect(cleanupAsText(snapshot, reply)).toBe(`See ${reviewLink} and ${annotationLink} `);
  });

  it("keeps a comment whose code the model changed", () => {
    const withCode = {
      ...draft(`see ${reviewLink} `),
      reviewComments: [{ ...review, text: "renam `usr_nmae`" }],
    };
    const reply = result({ text: "See ⟦1⟧", comments: [{ n: 1, text: "Rename `usr_name`" }] });
    const applied = applyCleanup(snapshotDraft(withCode, undefined, true)!, reply);
    expect(applied).toMatchObject({ text: `See ${reviewLink} `, reviewComments: [] });
  });

  it("replaces only the selection, with its surrounding space", () => {
    const text = "keep teh start fix teh end";
    const snapshot = snapshotDraft(draft(text), { start: 14, end: 22 }, true)!;
    expect(snapshot.masked.text).toBe("fix teh");
    expect(applyCleanup(snapshot, result({ text: "Fix the" })).text).toBe(
      "keep teh start Fix the end",
    );
  });

  it.each([
    ["run `npm t` in src/teh_file.ts", "Run ⟦1⟧ in ⟦2⟧", true],
    ["run `npm t` in src/teh_file.ts", "Run `npm test` in ⟦2⟧", false],
  ])("protects code and paths: %s to %s", (prompt, text, safe) => {
    const snapshot = snapshotDraft(draft(prompt), undefined, true)!;
    expect(isSafeCleanup(snapshot, result({ text }))).toBe(safe);
  });
});

it("notices an edited comment as well as edited text", () => {
  const snapshot = snapshotDraft(draft("fix teh bug"), undefined, true)!;
  expect(draftIsUnchanged(snapshot, draft("fix teh bug"))).toBe(true);
  expect(draftIsUnchanged(snapshot, draft("fix teh bug now"))).toBe(false);
  expect(
    draftIsUnchanged(snapshot, {
      ...draft("fix teh bug"),
      reviewComments: [{ ...review, text: "other" }],
    }),
  ).toBe(false);
});
