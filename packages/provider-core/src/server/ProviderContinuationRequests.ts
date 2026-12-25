import {
  MessageId,
  ProviderThreadId,
  RunId,
  ThreadId,
  ProviderTurnId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Notification,
  OrchestrationV2ReportBatchReceipt,
  OrchestrationV2ConversationMessage,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { Quiescence } from "@t3tools/shared/Quiescence";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";

export interface ProviderContinuationRequest {
  readonly threadId: ThreadId;
  readonly providerThreadId: ProviderThreadId;
  readonly driver: ProviderDriverKind;
  readonly detail: string | null;
  readonly notification?: OrchestrationV2Notification;
  readonly delegatedCompletion?: {
    readonly parentRunId: RunId;
    readonly generation: number;
    readonly messageId: MessageId;
  };
  /** Optional backoff before dispatching a retried delegated completion wake. */
  readonly delayMs?: number;
  /** adapter_buffered (default) ingests existing CLI output; message_text delivers app-owned wake text. */
  readonly delivery?: "adapter_buffered" | "message_text";
  readonly messageId?: MessageId;
  readonly dispatchIfCurrent?: <A, E, R>(
    effect: Effect.Effect<A, E, R>,
  ) => Effect.Effect<Option.Option<A>, E, R>;
  readonly clearIfCurrent?: () => Effect.Effect<void>;
  /** Called when the run this request dispatched ends without starting, such as a cancelled queued run. */
  readonly onRunEndedWithoutStarting?: () => Effect.Effect<void>;
}

export interface AgentMessageOffer {
  readonly id: `${string}-${string}-${string}-${string}-${string}`;
  readonly queuedRunId: RunId;
  readonly messageId: MessageId;
  readonly text: string;
  readonly attachments: OrchestrationV2ConversationMessage["attachments"];
  readonly createdBy: OrchestrationV2ConversationMessage["createdBy"];
  readonly creationSource: OrchestrationV2ConversationMessage["creationSource"];
  readonly senderThreadId?: OrchestrationV2ConversationMessage["senderThreadId"];
  readonly linkedSender?: OrchestrationV2ConversationMessage["linkedSender"];
  readonly createdAt?: OrchestrationV2ConversationMessage["createdAt"];
  readonly report?: {
    readonly createdAt: OrchestrationV2ConversationMessage["createdAt"];
    readonly notification: OrchestrationV2Notification;
  };
  readonly reportBatch?: OrchestrationV2ReportBatchReceipt | undefined;
  readonly batchable?: true;
}

export interface AgentMessageOfferRef {
  readonly id: string;
  readonly queuedRunId: RunId;
  readonly reportBatch?: OrchestrationV2ReportBatchReceipt | undefined;
}

export type ClaimAgentMessages = (input: {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly providerTurnId: ProviderTurnId;
}) => Effect.Effect<ReadonlyArray<AgentMessageOffer>>;

export type AcknowledgeAgentMessages = (input: {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly offers: ReadonlyArray<AgentMessageOfferRef>;
}) => Effect.Effect<void>;

/**
 * Fork: ordinary FYIs claimed for one root tool boundary. The claim already holds them durably as
 * unconfirmed; `settle` records whether the text left with the hook output.
 */
export interface BoundaryFyiClaim {
  readonly text: string;
  readonly count: number;
  /** `handed_off`: the text was returned to the CLI. `not_handed_off`: provably never returned. */
  readonly settle: (outcome: "handed_off" | "not_handed_off") => Effect.Effect<void>;
}

export type ClaimBoundaryFyis = (input: {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly providerTurnId: ProviderTurnId;
  readonly maxChars: number;
  /** Rechecked under the thread lock; false claims nothing (the hook gave up while waiting). */
  readonly stillWanted?: () => boolean;
}) => Effect.Effect<BoundaryFyiClaim | undefined>;

interface AgentMessageDelivery {
  readonly claim: ClaimAgentMessages;
  readonly acknowledge: AcknowledgeAgentMessages;
  /** Caller has fenced the producer and proved these inputs were never handed off. */
  readonly withdraw: AcknowledgeAgentMessages;
}

export interface TrackedProviderContinuationRequest {
  readonly request: ProviderContinuationRequest;
  /** Call once the work the request starts is tracked elsewhere. */
  readonly release: () => void;
  /** The request's dispatch committed or failed. */
  readonly settle: () => void;
}

/** The default drops requests; share the live layer with the worker that drains them. */
export class ProviderContinuationRequests extends Context.Reference<{
  readonly offer: (request: ProviderContinuationRequest) => Effect.Effect<void>;
  readonly take: Effect.Effect<TrackedProviderContinuationRequest>;
  readonly claimAgentMessages?: ClaimAgentMessages;
  readonly acknowledgeAgentMessages?: AcknowledgeAgentMessages;
  readonly withdrawAgentMessages?: AcknowledgeAgentMessages;
  readonly serveAgentMessages?: (delivery: AgentMessageDelivery) => Effect.Effect<void>;
  readonly claimBoundaryFyis?: ClaimBoundaryFyis;
  readonly serveBoundaryFyis?: (claim: ClaimBoundaryFyis) => Effect.Effect<void>;
  /** Counts a run that is on its way for the thread. Call the result once it is active or failed. */
  readonly track?: (threadId: ThreadId) => () => void;
  /** Ends when the next run on its way for the thread settles. Undefined when there is none. */
  readonly settled?: (threadId: ThreadId) => Effect.Effect<void> | undefined;
}>("@t3tools/provider-core/server/ProviderContinuationRequests", {
  defaultValue: () => ({ offer: () => Effect.void, take: Effect.never }),
}) {}

export const layer = Layer.effect(
  ProviderContinuationRequests,
  Effect.gen(function* () {
    const quiescence = yield* Quiescence;
    const queue = yield* Queue.unbounded<TrackedProviderContinuationRequest>();
    const delivery = yield* Ref.make<AgentMessageDelivery>({
      claim: () => Effect.succeed([]),
      acknowledge: () => Effect.void,
      withdraw: () => Effect.void,
    });
    const boundaryFyis = yield* Ref.make<ClaimBoundaryFyis>(() => Effect.undefined);
    const open = new Map<ThreadId, { count: number; next: Deferred.Deferred<void> }>();
    const track = (threadId: ThreadId) => {
      const entry = open.get(threadId) ?? { count: 0, next: Deferred.makeUnsafe<void>() };
      entry.count += 1;
      open.set(threadId, entry);
      return () => {
        const settled = entry.next;
        entry.count -= 1;
        entry.next = Deferred.makeUnsafe<void>();
        if (entry.count === 0) open.delete(threadId);
        Deferred.doneUnsafe(settled, Exit.void);
      };
    };
    return {
      offer: Effect.fn("ProviderContinuationRequests.offer")(function (
        request: ProviderContinuationRequest,
      ) {
        return Effect.suspend(() => {
          const release = quiescence.enqueue();
          const settle = track(request.threadId);
          return Queue.offer(queue, { request, release, settle }).pipe(
            Effect.onInterrupt(() =>
              Effect.sync(() => {
                release();
                settle();
              }),
            ),
            Effect.asVoid,
          );
        });
      }),
      take: Queue.take(queue),
      claimAgentMessages: Effect.fn("ProviderContinuationRequests.claimAgentMessages")((input) =>
        Ref.get(delivery).pipe(Effect.flatMap((served) => served.claim(input))),
      ),
      acknowledgeAgentMessages: Effect.fn("ProviderContinuationRequests.acknowledgeAgentMessages")(
        (input) => Ref.get(delivery).pipe(Effect.flatMap((served) => served.acknowledge(input))),
      ),
      withdrawAgentMessages: Effect.fn("ProviderContinuationRequests.withdrawAgentMessages")(
        (input) => Ref.get(delivery).pipe(Effect.flatMap((served) => served.withdraw(input))),
      ),
      serveAgentMessages: Effect.fn("ProviderContinuationRequests.serveAgentMessages")((served) =>
        Ref.set(delivery, served),
      ),
      claimBoundaryFyis: Effect.fn("ProviderContinuationRequests.claimBoundaryFyis")((input) =>
        Ref.get(boundaryFyis).pipe(Effect.flatMap((claim) => claim(input))),
      ),
      serveBoundaryFyis: Effect.fn("ProviderContinuationRequests.serveBoundaryFyis")((claim) =>
        Ref.set(boundaryFyis, claim),
      ),
      track,
      settled: (threadId: ThreadId) => {
        const entry = open.get(threadId);
        return entry === undefined ? undefined : Deferred.await(entry.next);
      },
    };
  }),
);
