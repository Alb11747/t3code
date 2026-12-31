import { EventId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";
import * as Effect from "effect/Effect";
import { isActiveRun } from "./CommandPolicy.ts";
import { cancelledBeforeStart } from "./RestartBackgroundNote.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";

// A pre-existing hold (including one written before ownership was recorded) needs
// its original release. Repeated transport failures can only renew their own holds.
export function providerQueueHold(run: OrchestrationV2Run, outage: boolean) {
  return {
    queueHeld: true,
    outageHeld:
      outage && !run.deliveryUncertain && (!run.queueHeld || run.outageHeld)
        ? (true as const)
        : undefined,
  };
}

export function inheritedQueueHold(
  holds: ReadonlyArray<OrchestrationV2Run>,
  setupPending: boolean,
) {
  return {
    queueHeld: true,
    outageHeld:
      !setupPending &&
      holds.length > 0 &&
      holds.every((run) => run.outageHeld && !run.deliveryUncertain)
        ? (true as const)
        : undefined,
  };
}

export function outageReleases({
  runs,
  messages,
}: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">) {
  const held = runs.filter(
    (run) => run.status === "queued" && run.queueHeld && !run.deliveryUncertain,
  );
  const byId = new Map(messages.map((message) => [message.id, message]));
  // As in releaseUnattendedHolds, MCP sends wait for a held person even if the
  // agent message sorts first. Missing origin is never proof of an unattended send.
  const personHeld = held.some((run) => {
    if (run.outageHeld || run.afterCompactionMessageId !== undefined) return false;
    const message = byId.get(run.userMessageId);
    return !message || (message.createdBy === "user" && message.scheduledTaskId === undefined);
  });
  return held.filter(
    (run) =>
      run.outageHeld && (!personHeld || byId.get(run.userMessageId)?.creationSource !== "mcp"),
  );
}

type RunUpdate = Extract<OrchestrationV2DomainEvent, { type: "run.updated" }>;

// A notice can supersede a terminal event before the queue reactor sees it.
// Only consecutive Claude transport failures keep the same recovery permission.
const supersedesOutage = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  run: OrchestrationV2Run,
  batch: ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  const failed = run.status === "failed";
  const { runs, providerThreads, turnItems } = yield* store.getThreadRecords(
    run.threadId,
    failed ? ["runs", "providerThreads", "turnItems"] : ["runs"],
    {
      runIds: [run.id],
      providerThreadIds: run.providerThreadId === null ? [] : [run.providerThreadId],
      turnItemTypes: ["error"],
      turnItemRunIds: [run.id],
    },
  );
  // A failed promotion goes straight from queued to failed. Removing an inbox
  // item or receiving a late update to a terminal run does not replace the turn.
  const prior = runs[0];
  if (!prior || !(isActiveRun(prior) || (failed && prior.status === "queued"))) return false;
  if (!failed || providerThreads[0]?.driver !== "claudeAgent") return true;
  const errors = batch.flatMap((e) =>
    e.type === "turn-item.updated" && e.payload.type === "error" ? [e.payload] : [],
  );
  return latestRootProviderFailure(run, [...turnItems, ...errors])?.class !== "transport_error";
});

export const normalizeOutageHolds = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  batch: ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  const queues = new Map<
    ThreadId,
    {
      held: Map<RunId, OrchestrationV2Run>;
      owned: boolean;
      superseded?: RunUpdate;
    }
  >();
  for (const event of batch) {
    if (event.type !== "run.updated" && event.type !== "run.created") continue;
    const run = event.payload;
    // Startup can rewind an unaccepted turn. Its cancellation supersedes nothing.
    const terminal =
      event.type === "run.updated" &&
      run.status !== "queued" &&
      !isActiveRun(run) &&
      !cancelledBeforeStart(run);
    if (!terminal && !run.outageHeld) continue;
    let queue = queues.get(run.threadId);
    if (!queue) {
      const held = yield* store.getHeldQueuedRuns(run.threadId);
      queue = { held: new Map(held.map((r) => [r.id, r])), owned: held.some((r) => r.outageHeld) };
      queues.set(run.threadId, queue);
    }
    if (
      terminal &&
      queue.owned &&
      !queue.superseded &&
      (yield* supersedesOutage(store, run, batch))
    ) {
      queue.superseded = event;
    }
  }
  if (!queues.size) return batch;
  const updated = new Set<RunId>();
  const result = batch.map((event) => {
    if (event.type !== "run.updated" && event.type !== "run.created") return event;
    const run = event.payload;
    updated.add(run.id);
    if (!run.outageHeld) return event;
    // A send or edit planned before a terminal write must not restore ownership.
    const { held, owned, superseded } = queues.get(run.threadId)!;
    const stale =
      event.type === "run.created" ? !owned : held.has(run.id) && !held.get(run.id)?.outageHeld;
    return stale || superseded || run.status !== "queued"
      ? { ...event, payload: { ...run, outageHeld: undefined } }
      : event;
  });
  // Preserve the batch's own cancellation, promotion, position or other update.
  for (const [threadId, { held, superseded: event }] of queues) {
    if (!event) continue;
    for (const queued of held.values()) {
      if (!queued.outageHeld || updated.has(queued.id)) continue;
      result.push({
        type: "run.updated",
        id: EventId.make(`${event.id}:revoke-outage:${queued.id}`),
        threadId,
        runId: queued.id,
        providerInstanceId: queued.providerInstanceId,
        occurredAt: event.occurredAt,
        payload: { ...queued, outageHeld: undefined },
      });
    }
  }
  return result;
});
