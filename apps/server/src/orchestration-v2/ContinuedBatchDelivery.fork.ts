import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as Effect from "effect/Effect";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { receivingTurnAccepted } from "./ProviderTurnAcceptance.fork.ts";

/**
 * A restart continuation resumes the session that holds the cut run's whole prompt, so the
 * messages batched into it stay delivered. EventSink returns `queuedBatchMembers` to the queue.
 */
export const keepBatchForContinuation = ({
  queuedBatchMembers: continuedBatchMembers,
  ...run
}: OrchestrationV2Run): OrchestrationV2Run => ({ ...run, continuedBatchMembers });

/**
 * The cut runs from `sourceRunId` back whose kept batch must return to the queue, updated so that
 * EventSink returns it: unconfirmed when nothing continues them, or for the next prompt when a
 * fresh session replaced theirs. A turn that made progress confirms its own and earlier prompts.
 */
export const returnContinuedBatches = Effect.fn("ContinuedBatchDelivery.returnContinuedBatches")(
  function* (
    store: ProjectionStoreV2Shape,
    threadId: ThreadId,
    sourceRunId: RunId,
    outcome: "declined" | "fresh-session",
  ) {
    const updated: Array<OrchestrationV2Run> = [];
    let runId: RunId | undefined = sourceRunId;
    while (runId !== undefined) {
      const run: OrchestrationV2Run | undefined = yield* store.getRun(threadId, runId);
      if (run === undefined) break;
      const judged =
        outcome === "fresh-session" ? { ...run, queuedBatchPromptRejected: true as const } : run;
      if (yield* receivingTurnAccepted(store, judged)) break;
      runId = run.restartContinuationOfRunId;
      const { continuedBatchMembers: members = [], ...lead } = run;
      if (members.length === 0) {
        // Older prompts kept report IDs without their queue positions. Let EventSink
        // notify those senders when a fresh session cannot recover their reports.
        if (outcome === "fresh-session" && run.queuedReportMessageIds?.length)
          updated.push({ ...lead, queuedBatchPromptRejected: true });
        continue;
      }
      if (outcome === "declined") {
        updated.push({ ...lead, queuedBatchMembers: members });
        continue;
      }
      const { runs } = yield* store.getThreadRecords(threadId, ["runs"], {
        runIds: members.map((member) => member.runId),
      });
      const missing = yield* Effect.filter(members, (member) => {
        const messageId = runs.find((candidate) => candidate.id === member.runId)?.userMessageId;
        if (messageId === undefined) return Effect.succeed(false);
        // The new session's summary repeats messages, but no notifications.
        return store
          .getTurnItem({ threadId, itemId: derive.userTurnItem({ messageId }) })
          .pipe(Effect.map((item) => item?.type !== "user_message"));
      });
      updated.push({ ...lead, queuedBatchMembers: missing, queuedBatchPromptRejected: true });
    }
    return updated;
  },
);
