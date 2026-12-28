import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import type { RunId } from "@t3tools/contracts/baseSchemas";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import type * as DateTime from "effect/DateTime";

/** The names of the work that an account move keeps this thread's queue waiting for. */
export const queuedBackgroundWork = (
  runs: ReadonlyArray<OrchestrationV2Run>,
): ReadonlyArray<string> | undefined =>
  runs.find(
    (run) =>
      run.status === "queued" &&
      run.queueHeld !== true &&
      run.waitsForBackgroundWork !== undefined &&
      !run.waitsForBackgroundWork.reason,
  )?.waitsForBackgroundWork?.work;

export const queuedClaudeReplacement = (runs: ReadonlyArray<OrchestrationV2Run>) =>
  runs.find(
    (run) =>
      run.status === "queued" &&
      !run.queueHeld &&
      run.waitsForBackgroundWork?.reason === "claude_replacement",
  );

export const claudeReplacementNotice = (names: ReadonlyArray<string>) =>
  `Starting a new Claude process would stop work listed at queue time ${JSON.stringify(names)}. The waiting message retries automatically when the work ends or relevant settings change. Send now cannot skip it because messages stay in order. Wait, end the work (including any recurring job), restore the previous server setting if appropriate, or remove the waiting message.`;

/** One sentence for whoever sent a message that waits, or changed the account. */
export const backgroundWorkWaitNotice = (names: ReadonlyArray<string>): string =>
  `The account change waits until this thread's background work ends, because the new account needs a new Claude process and starting it would stop that work: ${names.join("; ")}.`;

/**
 * Whether the queue got past the latest turn and waits only for background work. Then a failure of
 * that turn no longer holds it: without the work, the next message would have started after it.
 */
export const waitsPastLatestRun = (runs: ReadonlyArray<OrchestrationV2Run>): boolean => {
  const latest = latestExecutedRun(runs);
  return (
    latest !== null &&
    runs.some(
      (run) =>
        run.status === "queued" &&
        run.queueHeld !== true &&
        run.waitsForBackgroundWork?.afterRunId === latest.id,
    )
  );
};

/** Shows `work` on the queued runs that wait for it and on `next`. Without a wait, clears them. */
export const backgroundWorkMarks = (
  runs: ReadonlyArray<OrchestrationV2Run>,
  occurredAt: DateTime.Utc,
  wait?: { readonly next: RunId; readonly work: ReadonlyArray<string> },
) => {
  const latest = latestExecutedRun(runs);
  return runs.flatMap((run) => {
    const mark = run.waitsForBackgroundWork;
    if (mark?.reason === "claude_replacement") return [];
    const afterRunId = run.id === wait?.next ? latest?.id : mark?.afterRunId;
    if (run.status !== "queued" || afterRunId === undefined) return [];
    if (mark?.afterRunId === afterRunId && mark.work.join("\n") === wait?.work.join("\n"))
      return [];
    return [
      {
        type: "run.updated" as const,
        threadId: run.threadId,
        runId: run.id,
        providerInstanceId: run.providerInstanceId,
        occurredAt,
        payload: {
          ...run,
          waitsForBackgroundWork: wait === undefined ? undefined : { work: wait.work, afterRunId },
        },
      },
    ];
  });
};
