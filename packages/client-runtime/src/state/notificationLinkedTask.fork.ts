import type {
  OrchestrationV2NotificationSource,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";

/**
 * The delegated task behind a result notice when it ran in a linked environment. Such a notice has
 * no child thread here, so its one task id names the agent. A notice for several tasks names none
 * of them, so it stays a summary.
 */
export function notificationLinkedTask(
  source: OrchestrationV2NotificationSource,
  subagents: ReadonlyArray<OrchestrationV2Subagent>,
): OrchestrationV2Subagent | null {
  if (source.kind !== "delegated_task" || source.childThreadId !== undefined) return null;
  const [taskId, ...others] = source.taskIds;
  if (taskId === undefined || others.length > 0) return null;
  const task = subagents.find((subagent) => subagent.id === taskId);
  return task?.childThreadId === null && task.remoteChild !== undefined ? task : null;
}
