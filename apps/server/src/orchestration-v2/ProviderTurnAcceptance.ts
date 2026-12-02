import type {
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts";

export const providerProgressTypes = [
  "assistant_message",
  "reasoning",
  "command_execution",
  "approval_request",
  "user_input_request",
] as const;

export function isProviderProgress(item: OrchestrationV2TurnItem): boolean {
  return item.providerTurnId !== null && providerProgressTypes.some((type) => type === item.type);
}

export function rootProviderTurns(
  run: OrchestrationV2Run,
  turns: ReadonlyArray<OrchestrationV2ProviderTurn>,
) {
  return turns.filter(
    (turn) =>
      turn.runAttemptId === run.activeAttemptId &&
      turn.nodeId === run.rootNodeId &&
      turn.startedAt !== null &&
      !turn.promptDropped,
  );
}

export function providerTurnConfirmsAcceptance(turn: OrchestrationV2ProviderTurn): boolean {
  if (turn.status === "completed") return true;
  const ref = turn.nativeTurnRef;
  // Codex publishes the native ID returned by the start RPC. ACP only uses a strong ID when
  // a provider supplies the prompt ID. Claude and Muse can publish local IDs before submission.
  return (
    ref?.strength === "strong" &&
    (ref.driver === "codex" ||
      ref.driver === "acpRegistry" ||
      ref.driver === "fx" ||
      ref.driver === "grok" ||
      ref.driver === "kiro")
  );
}
