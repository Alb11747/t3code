import { EventId } from "@t3tools/contracts/baseSchemas";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";
import * as Effect from "effect/Effect";
import { isActiveRun } from "./CommandPolicy.ts";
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

// A server notice can supersede this failure before the async queue reactor runs,
// and startup skips historical terminal reactions. Revoke ownership in the failure write.
export const revokeOutageHolds = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  event: Extract<OrchestrationV2DomainEvent, { type: "run.updated" }>,
  batch: ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  const run = event.payload;
  const held = (yield* store.getHeldQueuedRuns(run.threadId)).filter((r) => r.outageHeld);
  if (!held.length) return [];
  const { runs, providerThreads, turnItems } = yield* store.getThreadRecords(
    run.threadId,
    ["runs", "providerThreads", "turnItems"],
    {
      runIds: [run.id],
      providerThreadIds: run.providerThreadId === null ? [] : [run.providerThreadId],
      turnItemTypes: ["error"],
      turnItemRunIds: [run.id],
    },
  );
  // A late update to an already failed run has no claim on a newer hold.
  if (!runs.some(isActiveRun)) return [];
  const errors = batch.flatMap((e) =>
    e.type === "turn-item.updated" && e.payload.type === "error" ? [e.payload] : [],
  );
  if (
    providerThreads[0]?.driver === "claudeAgent" &&
    latestRootProviderFailure(run, [...turnItems, ...errors])?.class === "transport_error"
  )
    return [];
  return held.map((queued) => ({
    type: "run.updated" as const,
    id: EventId.make(`${event.id}:revoke-outage:${queued.id}`),
    threadId: run.threadId,
    runId: queued.id,
    providerInstanceId: queued.providerInstanceId,
    occurredAt: event.occurredAt,
    payload: { ...queued, outageHeld: undefined },
  }));
});
