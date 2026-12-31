import { EnvironmentId, ThreadId, RuntimeRequestId } from "@t3tools/contracts/baseSchemas";
import type { ThreadPendingUserInput } from "@t3tools/client-runtime/state/thread-requests";
import type { DraftComposerImageAttachment } from "../lib/composerImages";
import { questionAttachmentDraftKey } from "./question-attachments";
import { useSelectedThreadRequests } from "./use-selected-thread-requests";
import { appAtomRegistry } from "./atom-registry";
import { composerDraftsAtom } from "./use-composer-drafts";
import { expect, it } from "vite-plus/test";
import type { useThreadComposerState } from "./use-thread-composer-state";

export function runThreadTaskPermissionsForkSuite({
  grant,
  showQuestion,
  sentAnswers,
  editOnConfirmation,
  composer,
  enqueueCount,
  clearCount,
}: {
  grant: () => void;
  showQuestion: (request: ThreadPendingUserInput) => void;
  sentAnswers: () => unknown[];
  editOnConfirmation: (text: string) => void;
  composer: () => Pick<ReturnType<typeof useThreadComposerState>, "onSendMessage">;
  enqueueCount: () => number;
  clearCount: () => number;
}) {
  it("prompt-helper routes text and uploads by asking thread even with identical question IDs", async () => {
    grant();
    const environmentId = EnvironmentId.make("secondary");
    const requestId = RuntimeRequestId.make("shared");
    const threadId = ThreadId.make("thread");
    const helperId = ThreadId.make("helper");
    const request: ThreadPendingUserInput = {
      requestId,
      createdAt: "2026-12-30T00:00:00.000Z",
      responseCapability: "live",
      dismissible: false,
      questions: [
        { id: "name", header: "Name", question: "Which name?", multiSelect: false, options: [] },
      ],
    };
    showQuestion(request);
    const helper = { ref: { environmentId, threadId: helperId }, request };
    const draft = (id: string) => {
      const image: DraftComposerImageAttachment = {
        type: "image",
        id,
        name: id + ".png",
        mimeType: "image/png",
        sizeBytes: 5,
        previewUri: "file:///" + id,
        fileUri: "file:///" + id,
        uploadedAttachmentId: "uploaded-" + id,
        uploadEnvironmentId: environmentId,
      };
      return { text: "", attachments: [image] };
    };
    appAtomRegistry.set(composerDraftsAtom, {
      [questionAttachmentDraftKey(environmentId, threadId, requestId, "name")]: draft("main"),
      [questionAttachmentDraftKey(environmentId, helperId, requestId, "name")]: draft("helper"),
    });
    useSelectedThreadRequests().onChangeUserInputCustomAnswer(requestId, "name", "main reply");
    useSelectedThreadRequests(helper).onChangeUserInputCustomAnswer(
      requestId,
      "name",
      "private reply",
    );
    await useSelectedThreadRequests(helper).onSubmitUserInput();
    await useSelectedThreadRequests().onSubmitUserInput();
    expect(sentAnswers()).toMatchObject([
      {
        environmentId,
        input: {
          threadId: helperId,
          requestId,
          answers: { name: "private reply" },
          attachmentsByQuestionId: { name: [{ id: "uploaded-helper" }] },
        },
      },
      {
        environmentId,
        input: {
          threadId,
          requestId,
          answers: { name: "main reply" },
          attachmentsByQuestionId: { name: [{ id: "uploaded-main" }] },
        },
      },
    ]);
  });
  it("keeps a draft edited during the account check instead of sending the old text", async () => {
    grant();
    const { onSendMessage } = composer();
    editOnConfirmation("Keep my draft, and more");
    expect(await onSendMessage()).toBeNull();
    expect(enqueueCount()).toBe(0);
    expect(clearCount()).toBe(0);
    expect(await onSendMessage()).toBe("message");
  });
}
