import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ThreadId, type OrchestrationV2ThreadProjection } from "@t3tools/contracts";

import { makeClaudeBoundaryReceiptRecovery } from "./ClaudeBoundaryReceipts.fork.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";

it.effect("holds every offer left open at startup for delivery inspection", () =>
  Effect.gen(function* () {
    const threadId = ThreadId.make("recovery-thread");
    const projection = {
      thread: { id: threadId, archivedAt: null, deletedAt: null },
      runs: [
        ...["first", "second"].map((id) => ({
          id: `queued-${id}`,
          userMessageId: `message-${id}`,
          status: "queued",
          queueHeld: true,
          boundaryOffer: { id, targetRunId: "original-run", providerTurnId: "original-turn" },
        })),
        { id: "queued-plain", userMessageId: "message-plain", status: "queued" },
      ],
    } as unknown as OrchestrationV2ThreadProjection;
    const operations: unknown[] = [];
    const recover = yield* makeClaudeBoundaryReceiptRecovery.pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getRecoveryThreadIds: () => Effect.succeed([threadId]),
          }),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            getThreadRecords: () => Effect.succeed(projection),
            dispatch: (command) =>
              Effect.sync(() => {
                operations.push(command);
                return {} as never;
              }),
          }),
        ),
      ),
    );
    yield* recover;
    assert.deepEqual(
      operations,
      ["first", "second"].map((id) => ({
        type: "queued-message.promote-to-steer",
        commandId: `tool-boundary-abandon:${id}`,
        threadId,
        queuedRunId: `queued-${id}`,
        targetRunId: "original-run",
        boundaryOffer: { id, step: "abandon" },
      })),
    );
  }),
);
