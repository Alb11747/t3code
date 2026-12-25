type Arguments = Record<string, unknown>;

/** The tools whose `priority` is the thread's Priority mark. On `t3_thread_send` it means something else. */
const PRIORITY_MARK_TOOLS: ReadonlySet<string> = new Set([
  "t3_thread_configure",
  "t3_thread_launch",
]);

/** Why a call that gives the mark under both its names cannot run. Null counts as left out. */
export const priorityMarkConflict = (toolName: string, { priority, coordinator }: Arguments) =>
  PRIORITY_MARK_TOOLS.has(toolName) &&
  priority != null &&
  coordinator != null &&
  priority !== coordinator
    ? "`priority` and its older name `coordinator` have different values. Pass only `priority`."
    : undefined;

/** `priority` was called `coordinator` until 2026-12-25; saved instructions and prompts still say so. */
export function upgradePriorityMark(toolName: string, input: Arguments): Arguments {
  if (!PRIORITY_MARK_TOOLS.has(toolName) || input.coordinator === undefined) return input;
  const { coordinator, ...rest } = input;
  return { ...rest, priority: rest.priority ?? coordinator };
}

/** For a linked environment: an older one refuses `priority`, and a newer one reads both names. */
export function downgradePriorityMark(toolName: string, input: Arguments): Arguments {
  if (!PRIORITY_MARK_TOOLS.has(toolName) || input.priority === undefined) return input;
  const { priority, ...rest } = input;
  return { ...rest, coordinator: priority };
}
