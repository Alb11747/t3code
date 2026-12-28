import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ExecutionNode,
  OrchestrationV2ProviderThread,
  OrchestrationV2Run,
  OrchestrationV2RunAttempt,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import type { IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type { ProviderSessionManagerV2Shape } from "./ProviderSessionManager.ts";
import type { ThreadCommandExecutor } from "./ThreadCommandExecutor.ts";
import { isBufferedProviderNotification } from "./NotificationMailbox.ts";
import type { EventSinkV2Shape } from "./EventSink.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { queuedRunsInDeliveryOrder } from "./QueuedRunOrder.ts";

// Snapshot only published labels, never job prompts, tool inputs or output.
export function protectedWorkLabels(
  tasks: ReadonlyArray<{ readonly description?: string | undefined }>,
) {
  const names = new Set<string>();
  for (const { description } of tasks) {
    const label = description?.replace(/[\p{Cc}\p{Cf}\s]+/gu, " ").trim();
    if (label) names.add(Array.from(label).slice(0, 100).join(""));
    if (names.size === 5) break;
  }
  if (!names.size) return ["Claude background or scheduled work"];
  return tasks.length > names.size ? [...names, "and other work"] : [...names];
}

// Called under the command lock after the refused start's subscription has closed.
// A stale write means Stop or another attempt won. Only a storage error needs fallback.
export const parkRefusedClaudeRun = Effect.fn("parkRefusedClaudeRun")(function* (
  store: ProjectionStoreV2Shape,
  sink: EventSinkV2Shape,
  ids: IdAllocatorV2["Service"],
  run: OrchestrationV2Run,
  attempt: OrchestrationV2RunAttempt,
  node: OrchestrationV2ExecutionNode,
  provider: OrchestrationV2ProviderThread,
  startRuns: OrchestrationV2ThreadProjection["runs"],
  onPark: () => void,
) {
  const { threadId, id: runId, providerInstanceId } = run;
  const current = yield* store.getRun(threadId, runId);
  if (current?.status !== "running" || current.activeAttemptId !== attempt.id) return true;
  const item = yield* store.getTurnItem({
    threadId,
    itemId: ids.derive.userTurnItem({ messageId: run.userMessageId }),
  });
  if (
    !item ||
    item.runId !== runId ||
    (item.type !== "user_message" && item.type !== "notification") ||
    (item.type === "user_message" &&
      item.inputIntent !== "turn_start" &&
      item.inputIntent !== "queued_turn")
  )
    return false;
  const { runs } = yield* store.getThreadRecords(threadId, ["runs"], { runStatuses: ["queued"] });
  const { messages } = yield* store.getThreadRecords(threadId, ["messages"], {
    messageIds: runs.map((r) => r.userMessageId),
  });
  const now = yield* DateTime.now;
  const base = { threadId, runId, providerInstanceId, occurredAt: now };
  const allocate = () => ids.allocate.event({ threadId });
  const events: OrchestrationV2DomainEvent[] = [
    {
      ...base,
      id: yield* allocate(),
      type: "run.updated",
      payload: {
        ...current,
        status: "queued",
        startedAt: null,
        queuePosition: 1,
        waitsForBackgroundWork: {
          reason: "claude_replacement",
          // Only the failure already passed by this start is exempt. A later wake can fail too.
          afterRunId:
            latestExecutedRun(startRuns.filter((other) => other.id !== runId))?.id ?? runId,
          work: protectedWorkLabels(provider.pendingBackgroundTasks ?? []),
        },
      },
    },
    { ...base, id: yield* allocate(), type: "run-attempt.updated", payload: attempt },
    { ...base, id: yield* allocate(), type: "node.updated", nodeId: node.id, payload: node },
    {
      ...base,
      id: yield* allocate(),
      type: "turn-item.updated",
      payload: {
        ...item,
        ...(item.type === "user_message" ? { inputIntent: "queued_turn" as const } : {}),
        status: "pending",
        startedAt: null,
        completedAt: null,
        updatedAt: now,
      },
    },
    {
      ...base,
      id: yield* allocate(),
      type: "provider-thread.updated",
      payload: { ...provider, status: "idle", updatedAt: now },
    },
  ];
  for (const [index, other] of queuedRunsInDeliveryOrder({ runs, messages }).entries()) {
    if (other.queuePosition !== index + 2)
      events.push({
        ...base,
        id: yield* allocate(),
        type: "run.updated",
        runId: other.id,
        providerInstanceId: other.providerInstanceId,
        payload: { ...other, queuePosition: index + 2 },
      });
  }
  const result = yield* sink.writeIfRunCurrent({
    threadId,
    runId,
    activeAttemptId: attempt.id,
    expectedStatus: "running",
    updateProviderStatusOnly: true,
    unlessInterruptRequested: {
      requestId: ids.derive.runSignalTurnItem({ runId, signal: "interrupt-request" }),
      resultId: ids.derive.runSignalTurnItem({ runId, signal: "interrupt-result" }),
    },
    events,
  });
  if (result.committed) onPark();
  return true;
});

// Compare the settings the start actually read. A command can commit before
// the refusal registers, and ordinary progress also changes the thread timestamp.
export const claudeStartSettings = (thread: OrchestrationV2ThreadProjection["thread"]) =>
  JSON.stringify([
    thread.toolOverrides,
    thread.planUsageOnly,
    thread.interactionMode,
    thread.runtimeMode,
    thread.modelSelection,
    thread.pendingModelSelection,
    thread.providerInstanceId,
  ]);

// Called under the thread lock. The durable mark survives restart, but the process
// and its protected work do not. A failed lookup is not evidence that it exited.
export const selectParkedClaudeRun = Effect.fnUntraced(function* (
  projection: Pick<
    OrchestrationV2ThreadProjection,
    "thread" | "providerThreads" | "runs" | "messages"
  >,
  parked: OrchestrationV2Run,
  sessions: ProviderSessionManagerV2Shape,
  waits: ThreadCommandExecutor["Service"]["claudeWaits"],
  available: (
    projection: Pick<OrchestrationV2ThreadProjection, "thread" | "messages">,
    run: OrchestrationV2Run,
  ) => boolean,
  retry: boolean,
) {
  const { threadId } = parked;
  const hold = waits.parked.get(threadId);
  const resume = { run: parked, wakeThread: undefined };
  if (hold?.runId !== parked.id) return resume;
  const session = yield* sessions
    .get(hold.sessionId, { touchActivity: false })
    .pipe(Effect.orElseSucceed(() => undefined));
  if (!session) return;
  if (Option.isNone(session)) return resume;
  const live = session.value;
  const work = yield* live.workBlockingReplacement?.(threadId) ?? Effect.undefined;
  if (work?.wakeMessageId) {
    const wake = projection.runs.find(
      (r) =>
        r.status === "queued" &&
        r.userMessageId === work.wakeMessageId &&
        available(projection, r) &&
        projection.messages.some(
          (m) => m.id === r.userMessageId && isBufferedProviderNotification(m),
        ),
    );
    if (wake) {
      const wakeThread = projection.providerThreads.find(
        (t) =>
          t.id === work.providerThreadId &&
          t.providerSessionId === hold.sessionId &&
          t.nativeThreadRef?.nativeId === work.nativeThreadId,
      );
      if (!wakeThread || wake.providerInstanceId !== wakeThread.providerInstanceId) return;
      return { run: wake, wakeThread };
    }
  }
  if (
    retry ||
    hold.revision !== waits.revision ||
    hold.settings !== claudeStartSettings(projection.thread) ||
    (live.workBlockingReplacement && !work)
  )
    return resume;
});
