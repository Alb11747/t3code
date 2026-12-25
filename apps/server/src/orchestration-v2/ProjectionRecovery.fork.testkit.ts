import type { ProjectionRecoveryFixtures } from "./ProjectionRecovery.test.ts";
import { assert, it } from "@effect/vitest";
import { EventId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";

export function runProjectionRecoveryForkSuite({
  createThread,
  createRun,
  layerRecoveryTest,
}: ProjectionRecoveryFixtures) {
  it.effect.each(["startup", "shutdown"] as const)(
    "%s cancels queued buffered wakes and leaves durable messages to resume",
    (trigger) =>
      Effect.gen(function* () {
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
        const now = yield* DateTime.now;
        const bufferedThreads = [] as ThreadId[];
        const durableThreads = [] as ThreadId[];
        for (const kind of ["buffered", "user", "notification", "delegated"] as const) {
          const threadId = yield* createThread(`wake:${trigger}:${kind}`);
          const buffered = kind === "buffered";
          (buffered ? bufferedThreads : durableThreads).push(threadId);
          const messageId = MessageId.make(`message:${threadId}`);
          const runId = yield* createRun(threadId, "queued", {
            userMessageId: messageId,
            startedAt: null,
            queuePosition: 1,
          });
          yield* createRun(threadId, "completed", { ordinal: 2 });
          yield* projections.apply({
            id: EventId.make(`message:${threadId}`),
            type: "message.updated",
            threadId,
            runId,
            occurredAt: now,
            payload: {
              id: messageId,
              threadId,
              runId,
              nodeId: null,
              role: "user",
              text: "Queued work",
              attachments: [],
              streaming: false,
              createdAt: now,
              updatedAt: now,
              createdBy: kind === "user" ? "user" : "agent",
              creationSource: buffered ? "provider" : "server",
              ...(kind === "user" || kind === "delegated"
                ? {}
                : {
                    notification: {
                      source: { kind: "background_task" as const },
                      outcome: "updated" as const,
                      summary: "Background activity updated",
                    },
                  }),
              ...(kind === "delegated"
                ? { delegatedCompletion: { parentRunId: runId, generation: 1, taskIds: [] } }
                : {}),
            },
          });
        }
        assert.deepEqual(
          new Set(yield* projections.getRecoveryThreadIds("runtime")),
          new Set([...bufferedThreads, ...durableThreads]),
        );
        const summary = yield* recovery.reconcile(trigger);
        assert.equal(summary.terminalizedRuns, 1);
        for (const threadId of bufferedThreads) {
          const projection = yield* projections.getThreadProjection(threadId);
          assert.equal(projection.runs[0]?.status, "cancelled");
          assert.isNotNull(projection.runs[0]?.completedAt);
          assert.isNull(projection.runs[0]?.queuePosition);
          assert.equal(projection.runs[1]?.status, "completed");
        }
        for (const threadId of durableThreads) {
          const projection = yield* projections.getThreadProjection(threadId);
          assert.equal(projection.runs[0]?.status, "queued");
          assert.notEqual(projection.runs[0]?.queueHeld, true);
        }
        // Unheld, they are still queued work for startup to resume.
        assert.deepEqual(
          new Set(yield* projections.getRecoveryThreadIds("runtime")),
          new Set(durableThreads),
        );
      }).pipe(Effect.provide(layerRecoveryTest)),
  );
}
