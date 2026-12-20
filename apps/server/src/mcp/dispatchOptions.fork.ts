import type { OrchestratorMcpThreadSendInput } from "@t3tools/contracts";

export function sendOptionProblem(
  input: Pick<
    OrchestratorMcpThreadSendInput,
    "priority" | "mode" | "deliverWithinMinutes" | "expireAfterMinutes"
  >,
) {
  if (
    input.expireAfterMinutes !== undefined &&
    (input.priority !== "fyi" || input.deliverWithinMinutes !== undefined)
  ) {
    return "expireAfterMinutes requires priority:'fyi' without deliverWithinMinutes.";
  }
  if (input.priority === "fyi") {
    if (input.mode === "steer" || input.mode === "restart") {
      return "No message sent. For a passive FYI omit mode. For immediate delivery omit priority and deliverWithinMinutes.";
    }
  } else if (input.deliverWithinMinutes !== undefined) {
    return "deliverWithinMinutes applies only to priority:'fyi'.";
  }
  return undefined;
}

// Give advice only on rejected keys. A custom provider may advertise both.
export function effortHint(key: string, descriptors: ReadonlyArray<{ readonly id: string }>) {
  if (!["reasoningEffort", "reasoning_effort", "effort"].includes(key)) return "";
  const matches = descriptors.filter(({ id }) => id === "reasoningEffort" || id === "effort");
  return matches.length === 1 ? ` Use options.${matches[0]!.id} for this model.` : "";
}
