import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { type ComposerDraft } from "./use-composer-drafts";

export function runUseComposerDraftsForkSuite({
  clearComposerDraftContentState,
}: {
  clearComposerDraftContentState: typeof import("./use-composer-drafts").clearComposerDraftContentState;
}) {
  it("clears sent content and the account choice without clearing the selected model or workspace", () => {
    const draftKey = "environment-1:thread-1";
    const draft: ComposerDraft = {
      text: "/status",
      attachments: [],
      importedShareIds: ["share-1"],
      accountChoice: {
        sourceId: UsageLimitSourceId.make("hub"),
        account: "account-0123456789abcdef",
        stall: false,
      },
      modelSelection: {
        instanceId: ProviderInstanceId.make("codex"),
        model: "gpt-5.4",
        options: [{ id: "reasoningEffort", value: "xhigh" }],
      },
      workspaceSelection: {
        mode: "worktree",
        branch: "main",
        worktreePath: null,
      },
    };

    expect(clearComposerDraftContentState({ [draftKey]: draft }, draftKey)).toEqual({
      [draftKey]: {
        modelSelection: draft.modelSelection,
        workspaceSelection: draft.workspaceSelection,
        text: "",
        attachments: [],
      },
    });
  });
}
