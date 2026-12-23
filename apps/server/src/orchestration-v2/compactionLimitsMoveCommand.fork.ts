import type { OrchestrationV2ServerCommand } from "@t3tools/contracts";

/** An update that sets no limit and nothing else: it only moves a thread's old limits. */
export function isCompactionLimitsMove(command: OrchestrationV2ServerCommand): boolean {
  if (command.type !== "thread.metadata.update" || command.compactionLimits === undefined)
    return false;
  const {
    type: _type,
    commandId: _commandId,
    threadId: _threadId,
    compactionLimits,
    ...others
  } = command;
  return [...Object.values(compactionLimits), ...Object.values(others)].every(
    (value) => value === undefined,
  );
}
