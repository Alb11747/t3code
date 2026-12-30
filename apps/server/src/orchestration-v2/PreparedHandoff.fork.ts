export const HANDOFF_HEADING = "## Handoff";

export function handoffRequest(outgoing: string | undefined, pending: string | undefined) {
  if (!outgoing || !pending || outgoing === pending || outgoing === "claudeAgent") return {};
  return {
    handoffRequest: `The next provider cannot read this session's compactions. Make your final reply this turn a concise handoff starting with "${HANDOFF_HEADING}" on its own line. Include decisions and reasons, constraints, progress, pending work and recovery steps.`,
  };
}
