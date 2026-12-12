import {
  EventId,
  isDeliveredProviderTurn,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type RunId,
} from "@t3tools/contracts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type { EffectOutboxV2Shape } from "./EffectOutbox.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { isRestorableBatchMember, restoreBatchInbox } from "./QueuedAgentReportDelivery.fork.ts";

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

const requeueLeadBatch = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  run: OrchestrationV2Run,
  lead: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
  occurredAt: DateTime.Utc,
) {
  if (lead.status !== "cancelled" || lead.queuedBatchMembers !== undefined) return [];
  const { threadId } = lead;
  const messageIds = new Set(lead.queuedReportMessageIds ?? []);
  const candidates = runs.filter(
    (candidate) =>
      candidate.id !== lead.id &&
      candidate.status === "cancelled" &&
      messageIds.has(candidate.userMessageId),
  );
  if (candidates.length === 0) return [];
  const messages = yield* store.getMessagesById(
    threadId,
    candidates.map((candidate) => candidate.userMessageId),
  );
  const members: Array<OrchestrationV2Run> = [];
  for (const candidate of candidates) {
    const message = messages.get(candidate.userMessageId);
    if (message?.runId !== lead.id || !isRestorableBatchMember(message)) continue;
    const item = yield* store.getTurnItem({
      threadId,
      itemId: derive.userTurnItem({ messageId: message.id }),
    });
    if (item === null || item.type === "notification") members.push(candidate);
  }
  if (members.length === 0) return [];
  const terminal = {
    id: EventId.make(`event:continued-batch-requeue:${run.id}:${lead.id}`),
    type: "run.updated",
    threadId,
    runId: lead.id,
    providerInstanceId: lead.providerInstanceId,
    occurredAt,
    // The fresh session certainly lacks them, so they restore as plain queued, not unconfirmed.
    payload: { ...lead, queuedBatchPromptRejected: true },
  } satisfies Extract<OrchestrationV2DomainEvent, { type: "run.updated" }>;
  const restored = yield* restoreBatchInbox(store, terminal, {
    ...lead,
    queuedBatchMembers: members.map(({ id }) => ({ runId: id, queuePosition: null })),
  });
  const requeued = new Set(
    restored.flatMap((event) => (event.type === "message.updated" ? [event.payload.id] : [])),
  );
  if (requeued.size === 0) return restored;
  const remaining = lead.queuedReportMessageIds?.filter((id) => !requeued.has(id)) ?? [];
  return [
    ...restored,
    {
      ...terminal,
      id: EventId.make(`${terminal.id}:lead`),
      payload: { ...lead, queuedReportMessageIds: remaining.length === 0 ? undefined : remaining },
    },
  ];
});

/**
 * A continuation that falls back to a fresh session gets a summary handoff that omits notification
 * items, so the batched FYIs delivered with its lead never reach the new session. They go back to
 * the queue as ordinary messages, which the next turn carries. Members kept as user_message
 * items ride in the summary and stay delivered. Every earlier continuation can lead a batch too.
 */
export const requeueContinuedBatch = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  run: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
  occurredAt: DateTime.Utc,
) {
  const byId = new Map(runs.map((candidate) => [candidate.id, candidate]));
  const events: Array<OrchestrationV2DomainEvent> = [];
  const sourceOf = ({ restartContinuationOfRunId: source }: OrchestrationV2Run) =>
    source === undefined ? undefined : byId.get(source);
  let lead = sourceOf(run);
  for (let step = 0; lead !== undefined && step < 8; step += 1) {
    events.push(...(yield* requeueLeadBatch(store, run, lead, runs, occurredAt)));
    lead = sourceOf(lead);
  }
  return events;
});
