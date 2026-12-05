import { CommandId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";

// Open offers left by a dead provider have no confirmed outcome.
export const makeClaudeBoundaryReceiptRecovery = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  return Effect.gen(function* () {
    for (const threadId of yield* projections.getRecoveryThreadIds("boundary-offers")) {
      yield* Effect.gen(function* () {
        const queued = yield* threads.getThreadRecords(threadId, ["runs"], {
          runStatuses: ["queued"],
        });
        if (queued.thread.archivedAt !== null || queued.thread.deletedAt !== null) return;
        for (const run of queued.runs) {
          const offer = run.boundaryOffer;
          if (run.status !== "queued" || offer === undefined) continue;
          yield* threads.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make(`tool-boundary-abandon:${offer.id}`),
            threadId,
            queuedRunId: run.id,
            targetRunId: offer.targetRunId,
            boundaryOffer: { id: offer.id, step: "abandon" },
          });
        }
      }).pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Provider boundary offer recovery failed", { threadId, cause }),
        ),
      );
    }
  }).pipe(Effect.withSpan("recoverClaudeBoundaryReceipts"));
});
