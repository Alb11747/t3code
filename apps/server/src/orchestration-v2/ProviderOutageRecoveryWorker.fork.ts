/**
 * Fork: once the endpoint answers a probe again, resumes threads a transport failure left holding
 * their queue. A cycle of failures stops after MAX_OUTAGE_RESUMES or OUTAGE_RECOVERY_WINDOW_MS, so
 * a provider that answers probes but fails turns cannot loop; state is in memory per server run.
 */
import { MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const OUTAGE_RECOVERY_WINDOW_MS = 24 * 60 * 60 * 1000;
const MAX_OUTAGE_RESUMES = 3;
/** Waits before each probe, from the failure on; the last one repeats. */
const OUTAGE_BACKOFF_MS = [30, 60, 120, 240, 480, 900].map((seconds) => seconds * 1000);
const CONTINUATION_PREFIX = "outage-resume:";

/** One cycle: a failure and the failures of the continuations recovery sent after it. */
interface OutageCycle {
  readonly since: number;
  runId: string;
  attempt: number;
  resumes: number;
  nextAtMs: number;
}

const backoff = (attempt: number) =>
  OUTAGE_BACKOFF_MS[Math.min(attempt, OUTAGE_BACKOFF_MS.length - 1)]!;

// Events that can make a thread a candidate or stop it being one; streaming items cannot.
const affectsOutageRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const due = DueHint.make();
  const cycles = new Map<ThreadId, OutageCycle>();
  yield* forkParked(
    Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
      affectsOutageRecovery(event) ? due.invalidate : Effect.void,
    ),
  );

  const recover = Effect.fnUntraced(function* (
    thread: ProjectionStore.ProjectionOutageRecoveryCandidate,
    nowMs: number,
  ) {
    const failedAtMs = DateTime.toEpochMillis(thread.failedAt);
    let cycle = cycles.get(thread.id);
    if (cycle !== undefined && cycle.runId !== thread.latestRunId) {
      // A failed continuation of ours carries its cycle on; any other run starts a new one.
      if (thread.failedRunMessageId.startsWith(CONTINUATION_PREFIX)) {
        cycle.runId = thread.latestRunId;
        cycle.nextAtMs = failedAtMs + backoff(cycle.attempt);
      } else cycle = undefined;
    }
    if (cycle === undefined) {
      cycle = {
        since: failedAtMs,
        runId: thread.latestRunId,
        attempt: 0,
        resumes: 0,
        nextAtMs: failedAtMs + backoff(0),
      };
      cycles.set(thread.id, cycle);
    }
    const current = cycle;
    if (
      current.resumes >= MAX_OUTAGE_RESUMES ||
      nowMs - current.since > OUTAGE_RECOVERY_WINDOW_MS
    ) {
      return Infinity;
    }
    if (current.nextAtMs > nowMs) return current.nextAtMs;
    const reachable = yield* orchestrator.providerEndpointReachable(thread.id);
    current.attempt += 1;
    // Unknown (no probe) leaves the thread to a person, as before.
    if (reachable === null) current.nextAtMs = Infinity;
    else if (!reachable) current.nextAtMs = nowMs + backoff(current.attempt);
    else {
      // After a resume only a new failure makes the thread due again; a refused one retries.
      current.nextAtMs = yield* orchestrator
        .resumeAfterOutage({
          threadId: thread.id,
          runId: thread.latestRunId,
          messageId: MessageId.make(`${CONTINUATION_PREFIX}${thread.id}:${thread.latestRunId}`),
        })
        .pipe(
          Effect.map((outcome) => {
            if (outcome === "resumed") current.resumes += 1;
            return Infinity;
          }),
          Effect.catchCause((cause) =>
            Effect.logWarning("orchestration-v2.outage-recovery.resume-failed", {
              threadId: thread.id,
              cause,
            }).pipe(Effect.as(nowMs + backoff(current.attempt))),
          ),
        );
    }
    return current.nextAtMs;
  });

  return Effect.fn("ProviderOutageRecoveryWorker.sweep")(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (yield* due.isIdle(nowMs)) return;
    const readVersion = yield* due.version;
    // A spent cycle stays until a later run replaces it; old ones only free memory.
    for (const [threadId, cycle] of cycles) {
      if (nowMs - cycle.since > 7 * OUTAGE_RECOVERY_WINDOW_MS) cycles.delete(threadId);
    }
    const candidates = yield* projections.getOutageRecoveryCandidates(
      DateTime.subtract(now, { milliseconds: OUTAGE_RECOVERY_WINDOW_MS }),
    );
    // Probes wait up to 10 seconds on a hung endpoint, so threads do not queue behind each other.
    const wakes = yield* Effect.forEach(candidates, (thread) => recover(thread, nowMs), {
      concurrency: 4,
    });
    yield* due.record(readVersion, Math.min(Infinity, ...wakes), nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("provider-outage-recovery", sweep());
  }),
);
