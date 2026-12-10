import {
  CommandId,
  type OrchestrationV2DomainEvent,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as NodeCrypto from "node:crypto";

import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { forkParked } from "../serverActivation.ts";
import { isActiveRun } from "./CommandPolicy.ts";
import { earliestTimedInboxRun, isTimedInboxRun } from "./FyiInbox.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

/**
 * Fork: delivers timed FYIs. A thread holding FYIs with deadlines gets one in-memory timer for the
 * earliest; if no turn has started by then, T3 starts one turn that delivers every pending FYI.
 * A turn that starts sooner consumes them as usual. Idle compaction's cache-expiry check calls
 * `flush` too, so a warm cache sends the waiting FYIs instead of a compaction.
 */
export class FyiFlush extends Context.Service<
  FyiFlush,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    /** The earliest pending deadline, from a read of the thread's queued runs. */
    readonly nextDeadline: (threadId: ThreadId) => Effect.Effect<DateTime.Utc | undefined>;
    /** Starts the FYI turn now, whatever the deadline. False when nothing was started. */
    readonly flush: (threadId: ThreadId) => Effect.Effect<boolean>;
  }
>()("t3/orchestration-v2/FyiFlush.fork/FyiFlush") {}

const ACTIVE_OR_QUEUED = ["queued", "preparing", "starting", "running", "waiting"] as const;

const touchesTimedInbox = (event: OrchestrationV2DomainEvent) =>
  (event.type === "run.created" || event.type === "run.updated") &&
  event.payload.inboxFlushAt !== undefined;

const endsRun = (event: OrchestrationV2DomainEvent) =>
  event.type === "run.updated" &&
  (event.payload.status === "completed" ||
    event.payload.status === "failed" ||
    event.payload.status === "interrupted" ||
    event.payload.status === "cancelled" ||
    // A released queue can let the FYI turn start.
    (event.payload.status === "queued" && event.payload.queueHeld === false));

export const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  // Threads that may hold timed FYIs, so the event stream reads only those.
  const watched = new Set<ThreadId>();

  const pending = Effect.fn("FyiFlush.pending")(function* (threadId: ThreadId) {
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], {
      runStatuses: [...ACTIVE_OR_QUEUED],
    });
    return { lead: earliestTimedInboxRun(runs), busy: runs.some(isActiveRun) };
  });

  const flushRun = Effect.fn("FyiFlush.flushRun")(function* (threadId: ThreadId, runId: RunId) {
    const outcome = yield* orchestrator
      .dispatch({
        type: "queued-run.start",
        // Unique per attempt: a refusal leaves a rejected receipt that a reused id would replay.
        commandId: CommandId.make(
          `server:fyi-flush:${encodeURIComponent(runId)}:${NodeCrypto.randomUUID()}`,
        ),
        threadId,
        runId,
        inboxFlush: true,
      })
      .pipe(
        Effect.as<"accepted" | "deferred" | "failed">("accepted"),
        // A turn, a held queue or a usage limit got there first; its end checks again.
        Effect.catchTags({
          OrchestratorDispatchError: (cause) =>
            Effect.logDebug("timed FYI flush deferred", { threadId, cause }).pipe(
              Effect.as("deferred" as const),
            ),
        }),
        Effect.catch((cause) =>
          Effect.logWarning("timed FYI flush failed", { threadId, cause }).pipe(
            Effect.as("failed" as const),
          ),
        ),
        // A recheck replaces the thread's timer; it must not cut a dispatch off before its start.
        Effect.uninterruptible,
      );
    if (outcome !== "accepted") return outcome;
    // An accepted flush whose start a guard stopped (a handoff, a restart continuation) leaves
    // the FYI passive and timed; nothing else wakes the timer then, so it tries again.
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], { runIds: [runId] });
    return runs[0] !== undefined && isTimedInboxRun(runs[0]) ? ("failed" as const) : "started";
  });

  // Lead run -> last pre-expiry attempt. A guard can accept a flush and start nothing, and the
  // cache-expiry check rechecks on thread events; the deadline timer retries within a minute.
  const lastAttempt = new Map<RunId, number>();
  const flush: FyiFlush["Service"]["flush"] = Effect.fn("FyiFlush.flush")(
    function* (threadId) {
      const { lead, busy } = yield* pending(threadId);
      if (lead === undefined || busy) return false;
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      if (nowMs - (lastAttempt.get(lead.id) ?? -Infinity) < 60_000) return false;
      lastAttempt.set(lead.id, nowMs);
      return (yield* flushRun(threadId, lead.id)) === "started";
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catch((cause) =>
          Effect.logWarning("timed FYI flush failed", { threadId, cause }).pipe(Effect.as(false)),
        ),
      ),
  );

  const nextDeadline: FyiFlush["Service"]["nextDeadline"] = (threadId) =>
    pending(threadId).pipe(
      Effect.map(({ lead }) => lead?.inboxFlushAt),
      Effect.catch((cause) =>
        Effect.logWarning("reading timed FYIs failed", { threadId, cause }).pipe(
          Effect.as(undefined),
        ),
      ),
    );

  const flushWhenDue = Effect.fn("FyiFlush.flushWhenDue")(
    function* (threadId: ThreadId) {
      while (true) {
        const { lead, busy } = yield* pending(threadId);
        if (lead === undefined) {
          watched.delete(threadId);
          return;
        }
        watched.add(threadId);
        // The running turn's end checks again.
        if (busy) return;
        const waitMs =
          DateTime.toEpochMillis(lead.inboxFlushAt) - DateTime.toEpochMillis(yield* DateTime.now);
        if (waitMs > 0) {
          yield* Effect.sleep(Duration.millis(waitMs));
          continue;
        }
        // A failure or a guarded start keeps the FYI timed: try again in a minute.
        if ((yield* flushRun(threadId, lead.id)) !== "failed") return;
        yield* Effect.sleep(Duration.minutes(1));
      }
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catch((cause) => Effect.logWarning("timed FYI check failed", { threadId, cause })),
      ),
  );

  const start: FyiFlush["Service"]["start"] = Effect.fn("FyiFlush.start")(function* () {
    // One timer per thread, for its earliest deadline; a recheck replaces it.
    const timers = yield* FiberMap.make<ThreadId>();
    const recheck = (threadId: ThreadId) => FiberMap.run(timers, threadId, flushWhenDue(threadId));
    yield* forkParked(
      Stream.runForEach(orchestrator.streamDomainEvents, (event) => {
        if (touchesTimedInbox(event)) {
          watched.add(event.threadId);
          return recheck(event.threadId);
        }
        return endsRun(event) && watched.has(event.threadId)
          ? recheck(event.threadId)
          : Effect.void;
      }).pipe(
        Effect.catchCause((cause) => Effect.logWarning("timed FYI event stream failed", { cause })),
      ),
    );
    // Timers live in memory; a restart rearms every thread still holding a timed FYI.
    yield* projections.getRecoveryThreadIds("timed-fyis").pipe(
      Effect.flatMap((threadIds) =>
        Effect.forEach(
          threadIds,
          (threadId) => {
            watched.add(threadId);
            return recheck(threadId);
          },
          { discard: true },
        ),
      ),
      Effect.catch((cause) =>
        Effect.logWarning("timed FYIs could not resume after start", { cause }),
      ),
    );
  });

  return FyiFlush.of({
    start,
    nextDeadline,
    flush,
  });
});

export const layer = Layer.effect(FyiFlush, make);
