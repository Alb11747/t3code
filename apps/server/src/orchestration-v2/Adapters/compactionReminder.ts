export const DEFAULT_ADVISORY_COMPACTION_THRESHOLD = 120_000;

export interface CompactionReminder {
  readonly usedTokens: number | undefined;
  readonly threshold: number;
  readonly idleBeforeMessageMs: number | null;
}

export function formatCompactionReminder(
  { usedTokens, threshold, idleBeforeMessageMs }: CompactionReminder,
  hasT3Mcp: boolean,
): string {
  return [
    `Last reported context: ${usedTokens ?? "unknown"} tokens used.`,
    `Advisory compaction threshold: ${threshold} tokens.`,
    idleBeforeMessageMs === null
      ? "Idle before this message: no earlier turn recorded."
      : `Idle before this message: ${Math.floor(idleBeforeMessageMs / 1000)} seconds.`,
    ...(hasT3Mcp
      ? [
          'At a useful milestone, you can compact and continue by queuing a message to your own thread with contextPolicy:"compact".',
        ]
      : []),
  ].join(" ");
}
