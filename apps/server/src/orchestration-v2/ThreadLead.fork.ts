import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";

type MetadataUpdate = Extract<OrchestrationV2Command, { readonly type: "thread.metadata.update" }>;

/** Unmarking forgets the place among leads, so a later mark starts at the default one. */
export function leadUpdate(
  thread: OrchestrationV2AppThread,
  command: Pick<MetadataUpdate, "lead" | "leadOrderKey">,
): Partial<OrchestrationV2AppThread> {
  if (command.lead === undefined && command.leadOrderKey === undefined) return {};
  const lead = command.lead ?? thread.lead === true;
  return {
    lead: lead ? true : undefined,
    leadOrderKey: lead ? (command.leadOrderKey ?? thread.leadOrderKey) : undefined,
  };
}

const LEAD_COMMAND_KEYS = new Set(["type", "commandId", "threadId", "lead", "leadOrderKey"]);

/** Marking or dragging a lead organizes the sidebar; it is not activity in the thread. */
export const onlyUpdatesLead = (command: MetadataUpdate): boolean =>
  (command.lead !== undefined || command.leadOrderKey !== undefined) &&
  Object.entries(command).every(
    ([key, value]) => value === undefined || LEAD_COMMAND_KEYS.has(key),
  );

/**
 * The run the latest user-written message belongs to; a steer belongs to the run it joined. A
 * message whose run was cancelled before it started, or was rolled back, gives way to the one
 * before it. `latestAnsweredMessageId` in ProjectionStore mirrors this.
 */
export function latestUserMessageRun(
  thread: Pick<OrchestrationV2AppThread, "lead" | "needsAttention">,
  newestUserMessages: ReadonlyArray<OrchestrationV2ConversationMessage>,
  runs: ReadonlyArray<OrchestrationV2Run>,
): OrchestrationV2ThreadShell["latestUserMessageRun"] {
  if (thread.lead !== true && thread.needsAttention == null) return undefined;
  const runById = new Map(runs.map((run) => [run.id, run]));
  for (const message of newestUserMessages) {
    if (message.createdBy !== "user" || message.scheduledTaskId !== undefined) continue;
    const run = message.runId === null ? undefined : runById.get(message.runId);
    if (run === undefined || run.status === "rolled_back") continue;
    if (run.status === "cancelled" && run.startedAt === null) continue;
    return { status: run.status, sentAt: message.updatedAt, completedAt: run.completedAt };
  }
  return undefined;
}

/** The lead fields both shell builders send; `foldChildren` sets the pattern of absent defaults. */
export const leadShellFields = (
  thread: Pick<OrchestrationV2AppThread, "lead" | "leadOrderKey">,
  answer: OrchestrationV2ThreadShell["latestUserMessageRun"],
): Pick<OrchestrationV2ThreadShell, "lead" | "leadOrderKey" | "latestUserMessageRun"> => ({
  ...(thread.lead === true ? { lead: true as const } : {}),
  ...(thread.leadOrderKey === undefined ? {} : { leadOrderKey: thread.leadOrderKey }),
  ...(answer === undefined ? {} : { latestUserMessageRun: answer }),
});
