import { openObligations } from "./SwitchObligations.fork.ts";
import type { EnvironmentId, RunAttemptId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2RunAttempt,
  OrchestrationV2AppThread,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderAdapterSessionRuntime } from "@t3tools/provider-core/server/ProviderAdapter";
import { historyCost } from "@t3tools/provider-core/server/handoffBudget";
import * as Redacted from "effect/Redacted";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import type { EffectOutboxV2Shape, OrchestrationEffectV2 } from "./EffectOutbox.ts";
import type { EventSinkV2Shape } from "./EventSink.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { prepareShadowContinuation } from "./SwitchContinuation.fork.ts";
import { switchScope } from "./SwitchProof.fork.ts";

// Only an in-process scripted session and its supervising fiber share this object.
// No wire option, environment setting or provider name can select a destination.
export const scriptedReceiver = Symbol("scripted switch receiver");
export type StartLease = Pick<OrchestrationEffectV2, "id" | "leaseOwner" | "attemptCount">;
type Mode = OrchestrationV2AppThread["runtimeMode"];
interface Trial {
  readonly receiver: {
    readonly transport?: object | undefined;
    readonly supportedRuntimeModes: ReadonlyArray<Mode>;
  };
  readonly onUnsupportedMode: () => void;
  readonly sourceAttempt: OrchestrationV2RunAttempt["id"];
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly source: RunId;
  readonly target: RunId;
  readonly attempt: RunAttemptId;
  readonly instance: ProviderInstanceId;
  readonly sequence: number;
  readonly outbox: Pick<EffectOutboxV2Shape, "get">;
  readonly history: Parameters<typeof prepareShadowContinuation>[3];
  readonly marker: Effect.Effect<string, string>;
}

const claimed = new WeakSet<Trial>();
export const supervisedTrial = Context.Reference<Trial | undefined>(
  "t3/orchestration-v2/SyntheticSwitch",
  { defaultValue: () => undefined },
);

export const scriptedTrial = (session: ProviderAdapterSessionRuntime) =>
  scriptedReceiver in session ? session[scriptedReceiver] : undefined;

// The caller already owns an ordinary manual start. This only narrows it to one
// receiver and one lease. No claims, retries or delivery receipts are created.
export const supervisedContext = Effect.fnUntraced(function* (
  trial: Trial,
  sink: EventSinkV2Shape,
  store: ProjectionStoreV2Shape,
  lease: StartLease | undefined,
  budget: number,
  mode: Mode,
  interrupted: Effect.Effect<boolean>,
  destination: import("@t3tools/provider-core/server/ProviderAdapter").ProviderAdapterTurnInput,
) {
  const { threadId, source, target, attempt, environmentId, instance } = trial;
  const scope = (yield* switchScope)?.(threadId, environmentId);
  if (scope && !trial.receiver.supportedRuntimeModes.includes(mode)) {
    trial.onUnsupportedMode();
    return;
  }
  if (!scope || !lease?.leaseOwner || lease.attemptCount !== 1 || budget < 1024) return;
  const through = yield* sink.latestSequence({ threadId });
  // Only startup bookkeeping may intervene after the supervisor bound the attempt.
  const changes = yield* sink
    .stream({
      threadId,
      afterSequence: trial.sequence,
      throughSequence: through,
    })
    .pipe(Stream.take(65), Stream.runCollect);
  if (
    through < trial.sequence ||
    changes.length > 64 ||
    changes.some(({ event }) => {
      switch (event.type) {
        case "provider-session.attached":
        case "provider-session.updated":
        case "provider-thread.updated":
        case "context-handoff.updated":
        case "context-transfer.updated":
          return false;
        case "run.updated":
        case "run-attempt.updated":
        case "node.updated":
          return event.runId !== target;
        case "turn-item.updated":
          return (
            event.runId !== target ||
            (event.payload.type !== "handoff" && event.payload.type !== "system_notice")
          );
        default:
          return true;
      }
    })
  )
    return;

  const checkCurrent = Effect.fn("SwitchSupervised.current")(function* (providerTurn?: string) {
    const end = yield* sink.latestSequence({ threadId });
    const dest = destination.providerThread;
    if (end !== through) {
      if (!providerTurn || end < through || dest.driver !== "claudeAgent") return false;
      const delta = yield* sink
        .stream({ threadId, afterSequence: through, throughSequence: end })
        .pipe(Stream.take(2), Stream.runCollect);
      const event = delta[0]?.event;
      if (
        delta.length !== 1 ||
        event?.type !== "provider-turn.updated" ||
        event.driver !== dest.driver ||
        event.threadId !== threadId ||
        event.nodeId !== destination.rootNodeId ||
        event.payload.completedAt !== null ||
        event.runId !== target ||
        event.providerInstanceId !== instance ||
        event.payload.id !== providerTurn ||
        event.payload.status !== "running" ||
        event.payload.nativeTurnRef?.driver !== dest.driver ||
        event.payload.nativeTurnRef.nativeId !== `turn:${attempt}` ||
        event.payload.ordinal !== destination.providerTurnOrdinal ||
        event.payload.providerThreadId !== dest.id ||
        event.payload.runAttemptId !== attempt ||
        event.payload.nodeId !== destination.rootNodeId
      )
        return false;
    }
    if (
      (yield* interrupted) ||
      (yield* switchScope)?.(threadId, environmentId) !== scope ||
      (yield* store.hasRunInterruptRequest(threadId, target))
    )
      return false;
    const row = Option.getOrUndefined(yield* trial.outbox.get(lease.id));
    if (
      row?.status !== "running" ||
      row.leaseOwner !== lease.leaseOwner ||
      row.attemptCount !== lease.attemptCount ||
      row.threadId !== threadId ||
      row.request.type !== "provider-turn.start" ||
      row.request.runId !== target
    )
      return false;
    const shell = yield* store.getThreadShell(threadId);
    const previous = yield* store.getRun(threadId, source);
    const run = yield* store.getRun(threadId, target);
    const { thread, attempts, runtimeRequests, providerThreads } = yield* store.getThreadRecords(
      threadId,
      ["attempts", "runtimeRequests", "providerThreads"],
      {
        providerThreadIds: [dest.id],
        runtimeRequestStatuses: ["pending"],
        attemptIds: [trial.sourceAttempt, attempt],
      },
    );
    const started = attempts.find((row) => row.id === trial.sourceAttempt);
    const receiving = attempts.find((row) => row.id === attempt);
    const loaded = providerThreads.find((p) => p.id === dest.id);
    return (
      loaded?.providerSessionId === dest.providerSessionId &&
      loaded?.providerInstanceId === instance &&
      loaded.driver === dest.driver &&
      loaded.nativeThreadRef?.nativeId === dest.nativeThreadRef?.nativeId &&
      receiving?.providerThreadId === dest.id &&
      receiving.rootNodeId === destination.rootNodeId &&
      receiving.nativeThreadId === dest.nativeThreadRef?.nativeId &&
      thread.interactionMode === destination.runtimePolicy.interactionMode &&
      started?.startedModes?.interactionMode === thread.interactionMode &&
      receiving.startedModes?.interactionMode === thread.interactionMode &&
      !runtimeRequests.length &&
      !!shell &&
      !shell.pendingRuntimeRequest &&
      !shell.latestRunStopRequested &&
      shell.archivedAt === null &&
      thread.id === threadId &&
      thread.deletedAt === null &&
      thread.runtimeMode === mode &&
      thread.planUsageOnly === true &&
      thread.codexFunding !== "allow-credits" &&
      started?.runId === source &&
      started.status === "interrupted" &&
      started.startedModes?.runtimeMode === mode &&
      started.providerInstanceId === previous?.providerInstanceId &&
      receiving?.runId === target &&
      receiving.status === "running" &&
      receiving.startedModes?.runtimeMode === mode &&
      receiving.providerInstanceId === instance &&
      previous?.activeAttemptId === trial.sourceAttempt &&
      !previous.allowCodexCredits &&
      previous?.threadId === threadId &&
      previous.status === "interrupted" &&
      previous.providerInstanceId !== instance &&
      run?.threadId === threadId &&
      run.manualContinuationOfRunId === source &&
      run.activeAttemptId === attempt &&
      run.providerThreadId === dest.id &&
      run.userMessageId === destination.message.messageId &&
      !receiving.recovery &&
      !run.restartContinuationOfRunId &&
      !run.usageLimitContinuationOfRunId &&
      !run.outageContinuationOfRunId &&
      !run.waitsForBackgroundWork &&
      !run.boundaryOffer &&
      run.providerInstanceId === instance &&
      run.status === "running" &&
      !run.allowCodexCredits &&
      !run.queueHeld &&
      !run.outageHeld &&
      !run.startHeld &&
      !run.codexUsageHold &&
      !run.deliveryUncertain &&
      (yield* sink.latestSequence({ threadId })) === end
    );
  });
  const current = (providerTurn?: string) =>
    checkCurrent(providerTurn).pipe(Effect.orElseSucceed(() => false));
  if (!(yield* current())) return;
  // Leave room for quoting. Check the actual transport cost before disclosure.
  const room = Math.floor((budget - historyCost([], "")) / 2);
  if (room < 1024) return;
  const draft = yield* prepareShadowContinuation(
    room,
    sink,
    { threadId, runId: source, environmentId },
    trial.history,
    yield* trial.marker.pipe(Effect.orElseSucceed(() => "")),
    store,
  );
  if (
    historyCost([], Redacted.value(draft.text).replaceAll("<", "\\u003c")) > budget ||
    draft.obligations.through !== through ||
    draft.stale ||
    draft.changes === "changed" ||
    draft.obligations.safeguards.stopRequested ||
    !(yield* current())
  )
    return;
  const claim = (valid: boolean, providerTurn?: string) =>
    Effect.suspend(() => {
      if (claimed.has(trial)) return Effect.succeed(false);
      claimed.add(trial);
      if (!valid) return Effect.succeed(false);
      // Reconcile non-event work outside the writer. Only the final delta and
      // indexed ownership checks belong inside the transaction.
      return Effect.gen(function* () {
        const at = yield* sink.latestSequence({ threadId });
        const work = yield* openObligations(sink, store, threadId, at);
        if (work.workRevision !== draft.workRevision) return false;
        return yield* sink.withProviderBatch(current(providerTurn));
      }).pipe(Effect.orElseSucceed(() => false));
    });
  return { text: draft.text, offer: claim(true), claim };
});
