import { assert } from "@effect/vitest";
import { CommandId, EventId, ProviderThreadId, type ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import { vi } from "vite-plus/test";

import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";

/**
 * The old parent's Stop walk has read its tasks and reached the child's subagents when the child
 * moves to a new parent (reparentSubagent). The grandchild, whose own parent did not change, now
 * belongs to the new parent's tree, so the walk leaves it running; a queued-run cancel decided
 * for the old parent leaves the moved child's queue alone. Expects `childThreadId` (delegated by
 * `oldParentThreadId`) to have a queued run, `grandchildThreadId` and its own subagent
 * `greatGrandchildThreadId` running ones, and the root `newParentThreadId` one run.
 */
export const verifyMovedSubtreeKeepsRunning = Effect.fn("verifyMovedSubtreeKeepsRunning")(
  function* (ids: {
    readonly oldParentThreadId: ThreadId;
    readonly newParentThreadId: ThreadId;
    readonly childThreadId: ThreadId;
    readonly grandchildThreadId: ThreadId;
    readonly greatGrandchildThreadId: ThreadId;
  }) {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const now = yield* DateTime.now;
    // The new parent's turn ran on a provider thread, so it can take the moved task's wake.
    const newParentRun = (yield* orchestrator.getThreadProjection(ids.newParentThreadId)).runs[0]!;
    yield* store.apply({
      id: EventId.make("event:stop-moved:new-parent-run"),
      type: "run.updated",
      threadId: ids.newParentThreadId,
      runId: newParentRun.id,
      occurredAt: now,
      payload: {
        ...newParentRun,
        providerThreadId: ProviderThreadId.make("provider-thread:stop-moved-new-parent"),
        status: "completed",
        startedAt: now,
        completedAt: now,
      },
    });
    // The child's own turn ended; it waits on its grandchild and its queued run.
    const [childRun] = (yield* orchestrator.getThreadProjection(ids.childThreadId)).runs;
    yield* store.apply({
      id: EventId.make("event:stop-moved:child-run"),
      type: "run.updated",
      threadId: ids.childThreadId,
      runId: childRun!.id,
      occurredAt: now,
      payload: { ...childRun!, status: "completed", startedAt: now, completedAt: now },
    });

    // An archived thread in the subtree still moves, with the active one below it. Archive
    // refuses a thread with running tasks; this one stands for a thread archived once its task
    // finished, whose own subagent later took a follow-up.
    const { thread: grandchildThread } = yield* orchestrator.getThreadProjection(
      ids.grandchildThreadId,
    );
    yield* store.apply({
      id: EventId.make("event:stop-moved:archive-grandchild"),
      type: "thread.archived",
      threadId: ids.grandchildThreadId,
      occurredAt: now,
      payload: { ...grandchildThread, archivedAt: now, updatedAt: now },
    });

    // The move lands once the walk has decided to look at the grandchild, before it stops it.
    let moved = false;
    const getThreadRecords = orchestrator.getThreadRecords;
    const readSpy = vi
      .spyOn(orchestrator, "getThreadRecords")
      .mockImplementation((threadId, fields, options) =>
        threadId === ids.grandchildThreadId && fields.length === 0 && !moved
          ? orchestrator
              .reparentSubagent({
                childThreadId: ids.childThreadId,
                parentThreadId: ids.newParentThreadId,
              })
              .pipe(
                Effect.tap(() => Effect.sync(() => (moved = true))),
                Effect.orDie,
                Effect.andThen(getThreadRecords(threadId, fields, options)),
              )
          : getThreadRecords(threadId, fields, options),
      );
    yield* threads
      .stopDelegatedTasks({
        threadId: ids.oldParentThreadId,
        commandId: CommandId.make("command:stop-moved:old-parent"),
      })
      .pipe(Effect.ensuring(Effect.sync(() => readSpy.mockRestore())));
    assert.isTrue(moved);
    const child = yield* orchestrator.getThreadProjection(ids.childThreadId);
    assert.equal(child.thread.lineage.parentThreadId, ids.newParentThreadId);
    const grandchild = yield* orchestrator.getThreadProjection(ids.grandchildThreadId);
    assert.isEmpty(grandchild.runs.filter((run) => run.status === "interrupted"));
    assert.isEmpty(grandchild.turnItems.filter((item) => item.type === "run_interrupt_request"));
    const greatGrandchild = yield* orchestrator.getThreadProjection(ids.greatGrandchildThreadId);
    assert.isEmpty(greatGrandchild.runs.filter((run) => run.status === "interrupted"));
    assert.deepEqual(
      [child, grandchild, greatGrandchild].map(({ thread }) => thread.lineage.rootThreadId),
      [ids.newParentThreadId, ids.newParentThreadId, ids.newParentThreadId],
    );

    // A cancel the old parent decided before the move leaves the queued run to its new parent.
    const queued = child.runs.find((run) => run.status === "queued")!;
    const cancel = (expected: ThreadId) =>
      orchestrator.dispatch({
        type: "queued-run.cancel",
        commandId: CommandId.make(`command:stop-moved:cancel:${expected}`),
        threadId: ids.childThreadId,
        runId: queued.id,
        expectedAncestorThreadIds: [expected],
      });
    const statusOf = Effect.map(
      orchestrator.getThreadProjection(ids.childThreadId),
      ({ runs }) => runs.find((run) => run.id === queued.id)?.status,
    );
    yield* cancel(ids.oldParentThreadId);
    assert.equal(yield* statusOf, "queued");
    yield* cancel(ids.newParentThreadId);
    assert.notEqual(yield* statusOf, "queued");
  },
);
