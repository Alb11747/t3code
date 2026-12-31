import type {
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";

// A pre-existing hold (including one written before ownership was recorded) needs
// its original release. Repeated transport failures can only renew their own holds.
export function providerQueueHold(run: OrchestrationV2Run, outage: boolean) {
  return {
    queueHeld: true,
    outageHeld:
      outage && !run.deliveryUncertain && (!run.queueHeld || run.outageHeld)
        ? (true as const)
        : undefined,
  };
}

export function inheritedQueueHold(
  holds: ReadonlyArray<OrchestrationV2Run>,
  setupPending: boolean,
) {
  return {
    queueHeld: true,
    outageHeld:
      !setupPending &&
      holds.length > 0 &&
      holds.every((run) => run.outageHeld && !run.deliveryUncertain)
        ? (true as const)
        : undefined,
  };
}

export function outageReleases({
  runs,
  messages,
}: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">) {
  const held = runs.filter(
    (run) => run.status === "queued" && run.queueHeld && !run.deliveryUncertain,
  );
  const byId = new Map(messages.map((message) => [message.id, message]));
  // As in reconcileQueueHolds, MCP sends wait for a held person even if the
  // agent message sorts first. Missing origin is never proof of an unattended send.
  const personHeld = held.some((run) => {
    if (run.outageHeld || run.afterCompactionMessageId !== undefined) return false;
    const message = byId.get(run.userMessageId);
    return !message || (message.createdBy === "user" && message.scheduledTaskId === undefined);
  });
  return held.filter(
    (run) =>
      run.outageHeld && (!personHeld || byId.get(run.userMessageId)?.creationSource !== "mcp"),
  );
}
