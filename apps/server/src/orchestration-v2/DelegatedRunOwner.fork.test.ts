import { ProjectionStoreThreadNotFoundError } from "./ProjectionStore.ts";
import { assert, it } from "@effect/vitest";
import { NodeId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Run,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";

import {
  type DelegatedChild,
  isRouterDelegateRun,
  type TaskRecords,
} from "./DelegatedRunOwner.fork.ts";

type Task = Pick<
  OrchestrationV2Subagent,
  "origin" | "childThreadId" | "result" | "completionDelivery" | "status"
>;

it.effect("marks a child's runs as delegated only while they work for a task", () =>
  Effect.gen(function* () {
    const originalTaskId = NodeId.make("task-original");
    const child: DelegatedChild = {
      id: ThreadId.make("thread-child"),
      forkedFrom: { type: "node", nodeId: originalTaskId },
      archivedAt: null,
      deletedAt: null,
      lineage: { parentThreadId: ThreadId.make("thread-parent"), relationshipToParent: "subagent" },
    };
    let original: Task = {
      origin: "app_owned",
      childThreadId: child.id,
      result: null,
      status: "running",
    };
    const projections: TaskRecords<Task, never> = {
      getThreadRecords: (_threadId, _fields, filter) =>
        Effect.succeed({
          thread: { archivedAt: null, deletedAt: null },
          subagents: filter.subagentIds.includes(originalTaskId) ? [original] : [],
        }),
    };
    const delegated = (run: Pick<OrchestrationV2Run, "delegatedTaskId">) =>
      isRouterDelegateRun(projections, child, run);

    // The first run carries no task; the child's fork point names it.
    assert.isTrue(yield* delegated({}));
    // A restart or usage-limit continuation of that run is untagged too, and the task is still open.
    const continuation: Pick<
      OrchestrationV2Run,
      "delegatedTaskId" | "usageLimitContinuationOfRunId"
    > = { usageLimitContinuationOfRunId: RunId.make("run-first") };
    assert.isTrue(yield* delegated(continuation));

    assert.isFalse(
      yield* isRouterDelegateRun(
        {
          getThreadRecords: (threadId) =>
            Effect.fail(new ProjectionStoreThreadNotFoundError({ threadId })),
        },
        child,
        {},
      ),
    );

    original = { ...original, result: "Done.", status: "completed" };
    // Once the task settles, the user's next turn in the child is interactive.
    assert.isFalse(yield* delegated({}));
    // A follow-up task names itself on its runs, and its continuations copy it.
    assert.isTrue(yield* delegated({ delegatedTaskId: NodeId.make("task-follow-up") }));
    // A coordinator's turns are never delegated work, even for a task it runs.
    assert.isFalse(
      yield* isRouterDelegateRun(
        projections,
        { ...child, routerCoordinator: true },
        { delegatedTaskId: NodeId.make("task-follow-up") },
      ),
    );
  }),
);
