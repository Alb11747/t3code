/**
 * Fork: once the endpoint answers a probe again, resumes threads a transport failure left holding
 * their queue. Stops after MAX_OUTAGE_RESUMES or OUTAGE_RECOVERY_WINDOW_MS so a provider that
 * answers probes but fails turns cannot loop; backoff state is in memory, so a restart resets it.
 */
import {
  CommandId,
  MessageId,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

const OUTAGE_RECOVERY_WINDOW_MS = 24 * 60 * 60 * 1000;
const MAX_OUTAGE_RESUMES = 3;
/** Waits before each probe, from the failure on; the last one repeats. */
const OUTAGE_BACKOFF_MS = [30, 60, 120, 240, 480, 900].map((seconds) => seconds * 1000);

interface OutageState {
  readonly since: number;
  runId: string;
  attempt: number;
  resumes: number;
  nextAtMs: number;
}

const backoff = (attempt: number) =>
  OUTAGE_BACKOFF_MS[Math.min(attempt, OUTAGE_BACKOFF_MS.length - 1)]!;

function outageResumeCommand(
  thread: ProjectionStore.ProjectionOutageRecoveryCandidate,
): OrchestrationV2Command {
  const identity = `${thread.id}:${thread.latestRunId}`;
  // The failure holds queued messages; resuming them goes on with the work.
  if (thread.hasQueuedRuns) {
    return {
      type: "queue.resume",
      commandId: CommandId.make(`outage-resume-queue:${identity}`),
      threadId: thread.id,
    };
  }
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`outage-resume:${identity}`),
    messageId: MessageId.make(`outage-resume:${identity}`),
    threadId: thread.id,
    text: "Continue where you left off.",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}

// Events that can make a thread a candidate or stop it being one; streaming items cannot.
const affectsOutageRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const due = DueHint.make();
  const states = new Map<ThreadId, OutageState>();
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
    let state = states.get(thread.id);
    if (state === undefined) {
      state = {
        since: failedAtMs,
        runId: thread.latestRunId,
        attempt: 0,
        resumes: 0,
        nextAtMs: failedAtMs + backoff(0),
      };
      states.set(thread.id, state);
    } else if (state.runId !== thread.latestRunId) {
      // A later failure within the window, often of the turn a resume started, keeps the backoff.
      state.runId = thread.latestRunId;
      state.nextAtMs = failedAtMs + backoff(state.attempt);
    }
    if (state.resumes >= MAX_OUTAGE_RESUMES || nowMs - state.since > OUTAGE_RECOVERY_WINDOW_MS) {
      return Infinity;
    }
    if (state.nextAtMs > nowMs) return state.nextAtMs;
    const reachable = yield* orchestrator.providerEndpointReachable(thread.id);
    if (reachable === null) {
      // The adapter cannot tell, so a person decides, as before.
      state.nextAtMs = Infinity;
      return Infinity;
    }
    state.attempt += 1;
    if (!reachable) {
      state.nextAtMs = nowMs + backoff(state.attempt);
      return state.nextAtMs;
    }
    state.resumes += 1;
    const current = state;
    // After a resume only a new failure of the thread makes it due again; a refused one retries.
    return yield* threads.dispatch(outageResumeCommand(thread)).pipe(
      Effect.as(Infinity),
      Effect.catchCause((cause) =>
        Effect.logWarning("orchestration-v2.outage-recovery.dispatch-failed", {
          threadId: thread.id,
          cause,
        }).pipe(Effect.as(nowMs + backoff(current.attempt))),
      ),
      Effect.tap((nextAtMs) => Effect.sync(() => (current.nextAtMs = nextAtMs))),
    );
  });

  return Effect.fn("ProviderOutageRecoveryWorker.sweep")(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (yield* due.isIdle(nowMs)) return;
    const readVersion = yield* due.version;
    for (const [threadId, state] of states) {
      if (nowMs - state.since > OUTAGE_RECOVERY_WINDOW_MS) states.delete(threadId);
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
