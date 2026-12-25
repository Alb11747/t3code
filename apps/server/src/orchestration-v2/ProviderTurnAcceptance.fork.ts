import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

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

/**
 * Whether the run's prompt reached the provider for good. With `queuedBatchPromptRejected`, such as
 * when a fresh session replaced the one that took the prompt, a native turn ID proves nothing for
 * the next prompt, and only a finished turn or real progress counts.
 */
export const receivingTurnAccepted = Effect.fnUntraced(function* (
  store: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  run: OrchestrationV2Run,
  pending: ReadonlyArray<OrchestrationV2DomainEvent> = [],
) {
  if (run.status === "completed") return true;
  if (run.activeAttemptId === null) return false;
  const { providerTurns, turnItems } = yield* store.getThreadRecords(
    run.threadId,
    ["providerTurns", "turnItems"],
    {
      providerTurnAttemptIds: [run.activeAttemptId],
      turnItemRunIds: [run.id],
      turnItemTypes: providerProgressTypes,
    },
  );
  const turnsById = new Map(providerTurns.map((turn) => [turn.id, turn]));
  const items = [...turnItems];
  for (const event of pending) {
    if (event.threadId !== run.threadId) continue;
    if (
      event.type === "provider-turn.updated" &&
      event.payload.runAttemptId === run.activeAttemptId
    )
      turnsById.set(event.payload.id, event.payload);
    if (event.type === "turn-item.updated" && event.payload.runId === run.id)
      items.push(event.payload);
  }
  const turns = rootProviderTurns(run, [...turnsById.values()]);
  return (
    turns.some((turn) =>
      run.queuedBatchPromptRejected === true
        ? turn.status === "completed"
        : providerTurnConfirmsAcceptance(turn),
    ) ||
    items.some(
      (item) => isProviderProgress(item) && turns.some((turn) => turn.id === item.providerTurnId),
    )
  );
});
