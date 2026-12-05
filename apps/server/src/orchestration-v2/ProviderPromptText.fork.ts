import {
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  withMessageSenderNote,
} from "@t3tools/contracts";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import { isProviderCommand, outputInstructions } from "./runOutput.ts";

export type ProviderPromptMessage = Pick<
  OrchestrationV2ConversationMessage,
  | "text"
  | "attachments"
  | "context"
  | "createdBy"
  | "creationSource"
  | "linkedSender"
  | "scheduledTaskId"
  | "senderThreadId"
>;

export function providerPromptText(
  message: ProviderPromptMessage,
  outputSchema: OrchestrationV2Run["outputSchema"],
  options?: { readonly batchText?: string | undefined; readonly recoveryText?: string },
): string {
  const projected = projectComposerContextForProvider({
    text: options?.batchText ?? message.text,
    records: message.context?.records ?? [],
  });
  const text =
    options?.recoveryText ??
    (options?.batchText === undefined ? withMessageSenderNote(message, projected) : projected);
  return outputSchema === undefined || isProviderCommand(message)
    ? text
    : `${text}\n\n${outputInstructions(outputSchema)}`;
}
