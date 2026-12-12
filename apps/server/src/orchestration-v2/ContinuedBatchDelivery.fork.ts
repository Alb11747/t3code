import {
  isDeliveredProviderTurn,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderTurn,
  type RunId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type { EffectOutboxV2Shape } from "./EffectOutbox.ts";

/**
 * Recovery-cut batch leads whose prompt the provider took: the run has a delivered provider turn,
 * the same evidence a restart continuation needs before it resumes that prompt's native session.
 */
export function cutBatchLeadIds(
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  providerTurns: ReadonlyArray<Pick<OrchestrationV2ProviderTurn, "runAttemptId" | "promptDropped">>,
): ReadonlyArray<RunId> {
  return events.flatMap((event) =>
    event.type === "run.updated" &&
    event.payload.status === "cancelled" &&
    (event.payload.queuedBatchMembers?.length ?? 0) > 0 &&
    providerTurns.some(
      (turn) =>
        turn.runAttemptId === event.payload.activeAttemptId && isDeliveredProviderTurn(turn),
    )
      ? [event.payload.id]
      : [],
  );
}

/** Shutdown records the continuation before it cuts the run; see prepareForShutdown. */
export const hasPreparedContinuation = (outbox: Pick<EffectOutboxV2Shape, "get">, runId: RunId) =>
  outbox
    .get(`effect:restart-continuation:${runId}`)
    .pipe(
      Effect.map((effect) =>
        Option.exists(
          effect,
          (row) =>
            row.request.type === "provider-runtime.continue" &&
            (row.status === "pending" || row.status === "running"),
        ),
      ),
    );

/**
 * A restart continuation resumes its source's native session instead of resending its prompt, so
 * the members batched into that prompt are delivered with it. Without this, restoreBatchInbox
 * holds them as unconfirmed, where nothing starts or reports them.
 */
export function deliverBatchesWithContinuedLeads(
  events: Array<OrchestrationV2DomainEvent>,
  continuedLeadIds: ReadonlySet<RunId>,
): void {
  if (continuedLeadIds.size === 0) return;
  for (const [index, event] of events.entries()) {
    if (event.type !== "run.updated" || !continuedLeadIds.has(event.payload.id)) continue;
    const { queuedBatchMembers: _delivered, ...payload } = event.payload;
    events[index] = { ...event, payload };
  }
}
