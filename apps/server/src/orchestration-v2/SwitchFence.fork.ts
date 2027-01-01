import {
  OrchestrationV2Run,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

export class SwitchReservationConflict extends Schema.TaggedError<SwitchReservationConflict>()(
  "SwitchReservationConflict",
  {},
) {}

const reservedRun = (sql: SqlClient.SqlClient, threadId: ThreadId) =>
  sql<{ run_id: RunId }>`
    SELECT json_extract(payload_json, '$.runId') AS run_id FROM orchestration_v2_effect_outbox
    WHERE thread_id = ${threadId} AND status = 'pending'
      AND effect_type = 'provider-switch.reserve' LIMIT 1
  `.pipe(Effect.map((rows) => rows[0]));

export const hasSwitchReservation = (sql: SqlClient.SqlClient, threadId: ThreadId) =>
  reservedRun(sql, threadId).pipe(Effect.map(Boolean));

const sameRun = Schema.toEquivalence(OrchestrationV2Run);

// A control can update the existing starting run. It cannot replace its input,
// attempt or admission, or disguise a promotion as a preference change.
function isControl(before: OrchestrationV2Run, after: OrchestrationV2Run) {
  const hold = after.codexUsageHold;
  return (
    before.status === "starting" &&
    !!before.codexUsageHold &&
    hold?.token === before.codexUsageHold.token &&
    !sameRun(before, after) &&
    sameRun(after, {
      ...before,
      ...(after.startHeld ? { startHeld: after.startHeld } : {}),
      ...(after.allowCodexCredits ? { allowCodexCredits: true } : {}),
      ...(hold.reason === "paused" ? { codexUsageHold: hold } : {}),
    })
  );
}

// The owner never removes the pending run. Invalidate in the same writer
// transaction as a superseding choice, without restoring an obsolete snapshot.
// A send that crossed the uncertainty fence remains reserved for reconciliation.
export const invalidateUnsentSwitch = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
) {
  const now = DateTime.formatIso(yield* DateTime.now);
  const rows = yield* sql`
    UPDATE orchestration_v2_effect_outbox
    SET status = 'cancelled', completed_at = ${now}, updated_at = ${now}
    WHERE thread_id = ${threadId} AND status = 'pending'
      AND effect_type = 'provider-switch.reserve' AND attempt_count = 0
    RETURNING effect_id
  `;
  return rows.length > 0;
});

// Check inside the event writer's transaction. A standby can plan a start from
// an older projection. Blocking just its worker would leave a phantom active run.
export const guardSwitchStarts = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  store: ProjectionStoreV2Shape,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  const reservations = new Map<ThreadId, RunId | undefined>();
  const invalidate = new Set<ThreadId>();
  const ended = new Map<ThreadId, RunId>();
  for (const event of events) {
    const { threadId } = event;
    switch (event.type) {
      case "thread.model-selection-updated":
      case "thread.provider-switched":
      case "thread.runtime-mode-updated":
      case "thread.interaction-mode-updated":
      case "thread.tool-overrides-updated":
      case "thread.archived":
      case "thread.deleted":
        invalidate.add(threadId);
        continue;
      case "message.updated":
        if (event.payload.role !== "user") continue;
        break;
      case "thread.metadata-updated":
      case "run.created":
      case "run.updated":
        break;
      default:
        continue;
    }
    if (!reservations.has(threadId))
      reservations.set(threadId, (yield* reservedRun(sql, threadId))?.run_id);
    const id = reservations.get(threadId);
    if (!id) continue;
    if (event.type === "message.updated") {
      const run = yield* store.getRun(threadId, id);
      if (run?.userMessageId === event.payload.id) invalidate.add(threadId);
      continue;
    }
    if (event.type !== "run.created" && event.type !== "run.updated") {
      const before = yield* store.getThread(threadId);
      const after = event.payload;
      if (
        after.pendingModelSelection ||
        after.accountChoice ||
        before.planUsageOnly !== after.planUsageOnly ||
        before.codexFunding !== after.codexFunding ||
        before.codexQuotaWait !== after.codexQuotaWait ||
        before.routerCoordinator !== after.routerCoordinator
      )
        invalidate.add(threadId);
      continue;
    }
    const run = event.payload;
    // Queue holds have a release path only on queued runs. Moving back to
    // queued retires the reserved admission along with the unsent switch.
    if (event.type === "run.updated" && run.id === id) {
      if (run.status === "starting") {
        const before = yield* store.getRun(threadId, id);
        if (!before || !isControl(before, run)) return yield* new SwitchReservationConflict();
      }
      invalidate.add(threadId);
      if (run.status === "starting") continue;
      ended.set(threadId, id);
    }
    const recovery =
      run.restartContinuationOfRunId ??
      run.usageLimitContinuationOfRunId ??
      run.outageContinuationOfRunId ??
      run.manualContinuationOfRunId;
    if (
      run.status === "starting" ||
      run.status === "preparing" ||
      run.status === "running" ||
      run.status === "waiting" ||
      (event.type === "run.created" && run.status === "queued" && recovery)
    )
      return yield* new SwitchReservationConflict();
  }
  // A promotion may itself emit a model change. Check the entire batch first.
  for (const threadId of invalidate) {
    if (!(yield* invalidateUnsentSwitch(sql, threadId))) continue;
    const id = ended.get(threadId);
    if (!id) continue;
    // A direct pre-start interrupt may have no separate outbox cancellation.
    const before = yield* store.getRun(threadId, id);
    if (!before?.codexUsageHold) continue;
    const now = DateTime.formatIso(yield* DateTime.now);
    yield* sql`
      UPDATE orchestration_v2_effect_outbox
      SET status = 'cancelled', completed_at = ${now}, updated_at = ${now}
      WHERE thread_id = ${threadId} AND status = 'pending' AND effect_type = 'provider-turn.admit'
        AND effect_id = ${"effect:codex-usage-hold:" + before.codexUsageHold.token}
        AND json_extract(payload_json, '$.runId') = ${id}
    `;
  }
});
