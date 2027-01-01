import * as Provider from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";

type Turn = Provider.ProviderAdapterTurnInput;
type Actual = {
  transport: object;
  driver: string;
  thread: string;
  session: string;
  instance: string;
  native: string;
  prompt: string | undefined;
  safe: boolean;
  providerTurn?: string;
};
export const switchKey = "synthetic-switch";
const ticket = Symbol("offline supervised offer");
type Claim = (
  turn: Turn,
  actual?: Actual,
) => Effect.Effect<string, Provider.ProviderAdapterTurnStartError>;
export const offerFor = (turn: Turn) => (turn as Turn & { [ticket]?: Claim })[ticket];

// Only the fake transport and the in-process supervisor share a function identity.
// Do not retain the continuation on a turn, in app context, or in an SDK cache.
export function bindOffer(
  expected: Turn,
  transport: object,
  prompt: string,
  authorize: (valid: boolean, providerTurn?: string) => Effect.Effect<boolean>,
  text: Redacted.Redacted<string>,
) {
  const { threadId, runId, attemptId, rootNodeId, providerThread, message, modelSelection } =
    expected;
  const { id, providerSessionId, providerInstanceId, driver } = providerThread;
  const native = providerThread.nativeThreadRef?.nativeId;
  const messageId = message.messageId;
  const model = modelSelection.model;
  let pending: Redacted.Redacted<string> | undefined = text;
  const claim: Claim = Effect.fn("SwitchOffer.claim")(function* (turn: Turn, actual?: Actual) {
    const payload = pending;
    pending = undefined;
    const policy = turn.runtimePolicy;
    const dest = turn.providerThread;
    const valid =
      actual !== undefined &&
      actual.driver === driver &&
      actual.thread === threadId &&
      actual.transport === transport &&
      actual.safe &&
      !!native &&
      native === actual.native &&
      actual.session === providerSessionId &&
      actual.instance === providerInstanceId &&
      actual.prompt === prompt &&
      turn.threadId === threadId &&
      turn.appThread.id === threadId &&
      turn.runId === runId &&
      turn.attemptId === attemptId &&
      turn.rootNodeId === rootNodeId &&
      dest.appThreadId === threadId &&
      dest.id === id &&
      dest.driver === driver &&
      dest.providerSessionId === providerSessionId &&
      dest.providerInstanceId === providerInstanceId &&
      dest.nativeThreadRef?.nativeId === native &&
      dest.nativeThreadRef.driver === driver &&
      turn.message.messageId === messageId &&
      turn.message.text === prompt &&
      turn.modelSelection.instanceId === providerInstanceId &&
      turn.modelSelection.model === model &&
      policy.runtimeMode === "approval-required" &&
      policy.interactionMode === "default" &&
      !policy.allowCodexCredits &&
      (driver !== "codex" || policy.planUsageOnly === true) &&
      !turn.dropMismatchedThinking &&
      !turn.recovery &&
      !turn.resume &&
      !turn.restartContinuationOfRunId &&
      !turn.idleCompaction &&
      !turn.message.attachments.length &&
      !turn.message.attachedTexts?.length &&
      !turn.message.carriedSteerMessageIds?.length &&
      !turn.appContext?.length;
    if (!payload || !(yield* authorize(valid, actual?.providerTurn))) {
      return yield* new Provider.ProviderAdapterTurnStartError({
        driver,
        threadId,
        runId,
        providerThreadId: id,
        refusedBeforePrompt: true,
      });
    }
    return Redacted.value(payload).replaceAll("<", "\\u003c");
  });
  return { [ticket]: claim };
}

// Recovery and attachment paths may skip ordinary submission altogether. Never
// let an offline ticket take one of those paths or claim their pending input.
export function refuseVariant(turn: Turn) {
  const claim = offerFor(turn);
  if (
    !claim ||
    !(
      turn.resume ||
      turn.recovery ||
      turn.restartContinuationOfRunId ||
      turn.idleCompaction ||
      turn.dropMismatchedThinking ||
      turn.message.attachments.length ||
      turn.message.attachedTexts?.length ||
      turn.message.carriedSteerMessageIds?.length ||
      turn.providerThread.goal ||
      turn.message.text.startsWith("/")
    )
  )
    return;
  return claim(turn).pipe(Effect.asVoid);
}
