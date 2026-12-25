import type {
  OrchestrationV2ProviderTurn,
  OrchestrationV2RunAttempt,
} from "@t3tools/contracts/orchestrationV2";
import type { RunId } from "@t3tools/contracts/baseSchemas";
import type { RunUsageSummary } from "@t3tools/contracts/runUsage.fork";

// Allocation follows apps/server/scripts/task-usage.fork.ts: only complete root turns count.
type Attempt = Pick<
  OrchestrationV2RunAttempt,
  | "id"
  | "runId"
  | "rootNodeId"
  | "providerThreadId"
  | "providerInstanceId"
  | "nativeThreadId"
  | "providerTurnId"
  | "reason"
  | "startedAt"
  | "completedAt"
>;
type Turn = Pick<
  OrchestrationV2ProviderTurn,
  "id" | "runAttemptId" | "nodeId" | "providerThreadId" | "nativeTurnRef" | "nativeThreadRef"
> &
  Partial<Pick<OrchestrationV2ProviderTurn, "turnTokenUsage">>;

const strongId = (ref: Turn["nativeTurnRef"] | undefined) =>
  ref?.strength === "strong" ? ref.nativeId : null;

/** Null when the run has no attempts in `attempts`. */
export function summarizeRunUsage(
  records: {
    readonly attempts: ReadonlyArray<Attempt>;
    readonly providerTurns: ReadonlyArray<Turn>;
  },
  runId: RunId,
): RunUsageSummary | null {
  const attempts = records.attempts.filter((attempt) => attempt.runId === runId);
  if (attempts.length === 0) return null;
  const byId = new Map(attempts.map((attempt) => [attempt.id, attempt]));
  // Projection rows already replace late receipts per turn id. A provider can still
  // report one native turn under two rows (a steered attempt reusing a turn), so key
  // strong identities and keep the most complete report.
  const roots = new Map<string, Turn>();
  const seenAttempts = new Set<string>();
  let excludesNativeWork = false;
  for (const turn of records.providerTurns) {
    const attempt = turn.runAttemptId === null ? undefined : byId.get(turn.runAttemptId);
    if (attempt === undefined) continue;
    if (turn.nodeId !== attempt.rootNodeId || turn.providerThreadId !== attempt.providerThreadId) {
      excludesNativeWork = true;
      continue;
    }
    const nativeTurn = strongId(turn.nativeTurnRef);
    const nativeThread = strongId(turn.nativeThreadRef) ?? attempt.nativeThreadId ?? null;
    const key =
      nativeTurn && nativeThread
        ? JSON.stringify([attempt.providerInstanceId, nativeThread, nativeTurn])
        : turn.id;
    const previous = roots.get(key);
    if (
      previous === undefined ||
      (previous.turnTokenUsage?.usageStatus !== "complete" &&
        turn.turnTokenUsage?.usageStatus === "complete")
    )
      roots.set(key, turn);
    seenAttempts.add(attempt.id);
  }
  let inputTokens = 0;
  let outputTokens = 0;
  let cachedInputTokens: number | undefined = 0;
  let measuredTurns = 0;
  // An attempt whose turn is missing from these records (a windowed read) is unknown, not zero.
  let unmeasuredTurns = attempts.filter(
    (attempt) => attempt.providerTurnId !== null && !seenAttempts.has(attempt.id),
  ).length;
  for (const { turnTokenUsage: usage } of roots.values()) {
    // A local command's counters describe its result, not model work.
    if (usage?.localCommand) continue;
    // Claude reports a zero otherUsage on ordinary turns.
    if (
      usage?.hasSubagents ||
      (usage?.otherUsage && usage.otherUsage.inputTokens + usage.otherUsage.outputTokens > 0)
    )
      excludesNativeWork = true;
    if (usage?.usageStatus !== "complete") {
      unmeasuredTurns++;
      continue;
    }
    measuredTurns++;
    inputTokens += usage.inputTokens;
    outputTokens += usage.outputTokens;
    cachedInputTokens =
      cachedInputTokens === undefined || usage.cachedInputTokens === undefined
        ? undefined
        : cachedInputTokens + usage.cachedInputTokens;
  }
  const settled = attempts.every((attempt) => attempt.completedAt !== null);
  const starts = attempts.flatMap((attempt) => (attempt.startedAt ? [attempt.startedAt] : []));
  const elapsedMs =
    settled && starts.length > 0
      ? Math.max(
          0,
          Math.max(...attempts.map((attempt) => attempt.completedAt!.epochMilliseconds)) -
            Math.min(...starts.map((start) => start.epochMilliseconds)),
        )
      : null;
  const measured = measuredTurns > 0;
  return {
    runId,
    coverage: !measured ? "unknown" : unmeasuredTurns > 0 ? "partial" : "complete",
    inputTokens: measured ? inputTokens : null,
    outputTokens: measured ? outputTokens : null,
    ...(measured && cachedInputTokens !== undefined ? { cachedInputTokens } : {}),
    measuredTurns,
    unmeasuredTurns,
    attempts: attempts.length,
    retries: attempts.filter(
      (attempt) => attempt.reason === "retry" || attempt.reason === "provider_recovery",
    ).length,
    elapsedMs,
    excludesNativeWork,
  };
}
