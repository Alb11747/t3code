import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2AppThread,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import type { NodeId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";

type OwnerTask = Pick<
  OrchestrationV2Subagent,
  "origin" | "childThreadId" | "result" | "completionDelivery" | "status"
>;

/** The slice of ProjectionStoreV2 these lookups read. */
export interface TaskRecords<T extends OwnerTask, E> {
  readonly getThreadRecords: (
    threadId: ThreadId,
    fields: ReadonlyArray<"subagents">,
    filter: { readonly subagentIds: ReadonlyArray<NodeId> },
  ) => Effect.Effect<
    {
      readonly thread: Pick<OrchestrationV2AppThread, "archivedAt" | "deletedAt">;
      readonly subagents: ReadonlyArray<T>;
    },
    E
  >;
}

export type DelegatedChild = Pick<
  OrchestrationV2AppThread,
  "id" | "forkedFrom" | "archivedAt" | "deletedAt" | "routerCoordinator"
> & {
  readonly lineage: Pick<
    OrchestrationV2AppThread["lineage"],
    "parentThreadId" | "relationshipToParent"
  >;
};

/** The app-owned task in the parent thread that this child run works for, if any. */
export const delegatedOwner = Effect.fnUntraced(function* <T extends OwnerTask, E>(
  projections: TaskRecords<T, E>,
  child: DelegatedChild,
  run: Pick<OrchestrationV2Run, "delegatedTaskId">,
) {
  // The initial delegated run inherits its task identity from the child's fork point.
  const taskId =
    run.delegatedTaskId ??
    (child.forkedFrom?.type === "node" ? child.forkedFrom.nodeId : undefined);
  const ownerId = child.lineage.parentThreadId;
  if (
    taskId === undefined ||
    ownerId === null ||
    child.lineage.relationshipToParent !== "subagent" ||
    child.archivedAt !== null ||
    child.deletedAt !== null
  )
    return;
  const records = yield* projections
    .getThreadRecords(ownerId, ["subagents"], {
      subagentIds: [taskId],
    })
    .pipe(
      Effect.catchIf(
        (error) => Predicate.isTagged(error, "ProjectionStoreThreadNotFoundError"),
        () => Effect.undefined,
      ),
    );
  if (records === undefined) return;
  const { thread: owner, subagents } = records;
  const task = subagents[0];
  if (
    owner.archivedAt !== null ||
    owner.deletedAt !== null ||
    task?.origin !== "app_owned" ||
    task.childThreadId !== child.id
  )
    return;
  return { ownerId, task };
});

/**
 * Whether the quota router should treat this run as delegated work (`X-T3-Router-Delegate`).
 * Follow-ups carry their task on the run; the first task's untagged runs count while it is open.
 * A coordinator thread never does: the router's delegate pause would end its warm turns.
 */
export const isRouterDelegateRun = Effect.fnUntraced(function* <T extends OwnerTask, E>(
  projections: TaskRecords<T, E>,
  child: DelegatedChild,
  run: Pick<OrchestrationV2Run, "delegatedTaskId">,
) {
  if (child.routerCoordinator === true) return false;
  if (run.delegatedTaskId !== undefined) return true;
  const owner = yield* delegatedOwner(projections, child, run);
  return (
    owner !== undefined &&
    owner.task.result === null &&
    owner.task.completionDelivery?.state !== "disposed" &&
    isOrchestrationV2WorkActive(owner.task.status)
  );
});
