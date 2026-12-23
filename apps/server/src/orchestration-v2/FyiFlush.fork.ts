import {
  CommandId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";

import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";

import { forkParked } from "../serverActivation.ts";
import { watchDomainEvents } from "./DomainEventWatch.fork.ts";
import { isActiveRun } from "./CommandPolicy.ts";
import { isPassiveInboxRun } from "./QueuedRunOrder.ts";
import { earliestTimedInboxRun, isTimedInboxRun } from "./FyiInbox.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { isSubscriptionNotice } from "./SubscriptionNotice.fork.ts";
import { subscriptionNoticeAllowed } from "./ThreadSubscriptions.fork.ts";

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

/**
 * Changes that can make a held-back flush startable: a run is created, ends, queues or is
 * released, the thread's metadata (a handoff, its mode) changes, or its snooze or settlement, which
 * hold subscription reports back, changes. An update that leaves a run a
 * timed FYI is skipped unless it releases a held queue: a flush records its lead that way.
 */
const mayChangeEligibility = (event: OrchestrationV2DomainEvent) =>
  event.type === "run.created" ||
  (event.type === "run.updated" &&
    (!isTimedInboxRun(event.payload) || event.payload.queueHeld === false)) ||
  event.type === "thread.metadata-updated" ||
  event.type === "thread.snoozed" ||
  event.type === "thread.unsnoozed" ||
  // Pinning reopens a settled thread and ends a snooze without the events above.
  event.type === "thread.pinned" ||
  event.type === "thread.unsettled";

export const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const processStartMs = DateTime.toEpochMillis(yield* DateTime.now);
  let attempts = 0;
  // Threads that may hold timed FYIs, so the event stream reads only those.
  const watched = new Set<ThreadId>();

  const pending = Effect.fn("FyiFlush.pending")(function* (threadId: ThreadId) {
    const { thread, runs } = yield* projections.getThreadRecords(threadId, ["runs"], {
      runStatuses: [...ACTIVE_OR_QUEUED],
    });
    // A quiet review never brings back a thread that was put away: it waits out a snooze, and a
    // settled thread until it is reopened. A turn that starts anyway still takes it along.
    const { settledAt, snoozedUntil } = thread;
    const now = yield* DateTime.now;
    const snoozed = snoozedUntil != null && DateTime.isGreaterThan(snoozedUntil, now);
    const isQuiet = (run: OrchestrationV2Run) => isSubscriptionNotice(run.userMessageId);
    const wakes = runs
      .filter((run) => settledAt === null || !isQuiet(run))
      .map((run) =>
        snoozed && run.inboxFlushAt !== undefined && isQuiet(run)
          ? { ...run, inboxFlushAt: DateTime.max(run.inboxFlushAt, snoozedUntil) }
          : run,
      );
    let expiry: { at: number; runId: RunId } | undefined;
    for (const run of runs) {
      if (
        !isPassiveInboxRun(run) ||
        run.inboxExpiresAt === undefined ||
        run.boundaryOffer !== undefined
      )
        continue;
      const at = DateTime.toEpochMillis(run.inboxExpiresAt);
      if (expiry === undefined || at < expiry.at) expiry = { at, runId: run.id };
    }
    return {
      thread,
      lead: earliestTimedInboxRun(wakes),
      /** The lead of a flush right now, which can come before any deadline. */
      ready: earliestTimedInboxRun(wakes.filter((run) => !snoozed || !isQuiet(run))),
      busy: runs.some(isActiveRun),
      expiry,
      timed: runs.some(isTimedInboxRun),
    };
  });

  /** Starts the lead now if the normal start guard allows it. A refusal changes nothing. */
  const flushRun = Effect.fn("FyiFlush.flushRun")(function* (threadId: ThreadId, runId: RunId) {
    yield* orchestrator
      .dispatch({
        type: "queued-run.start",
        // Unique per attempt (this process's start time and a counter): a refusal leaves a
        // rejected receipt that a reused id would replay.
        commandId: CommandId.make(
          `server:fyi-flush:${encodeURIComponent(runId)}:${processStartMs}-${++attempts}`,
        ),

        threadId,
        runId,
        inboxFlush: true,
      })
      .pipe(
        Effect.catchTags({
          OrchestratorDispatchError: (cause) =>
            Effect.logDebug("timed FYI flush not startable yet", { threadId, cause }),
        }),
        Effect.catch((cause) => Effect.logWarning("timed FYI flush failed", { threadId, cause })),
        // A recheck replaces the thread's fiber; it must not cut a dispatch off before its start.
        Effect.uninterruptible,
      );
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], { runIds: [runId] });
    return runs[0] !== undefined && !isTimedInboxRun(runs[0]);
  });

  const flush: FyiFlush["Service"]["flush"] = Effect.fn("FyiFlush.flush")(
    function* (threadId) {
      const { thread, ready: lead, busy } = yield* pending(threadId);
      if (lead === undefined || busy) return false;
      if (isSubscriptionNotice(lead.userMessageId)) {
        const { messages } = yield* projections.getThreadRecords(threadId, ["messages"], {
          messageIds: [lead.userMessageId],
        });
        // Checked before the start, which could first pay for a compaction to deliver nothing.
        if (
          messages[0] === undefined ||
          !(yield* subscriptionNoticeAllowed(messages[0], thread, projections.findThread))
        ) {
          yield* orchestrator
            .dispatch({
              type: "queued-run.cancel",
              commandId: CommandId.make(
                `server:subscription-cancel:${lead.userMessageId}:${processStartMs}-${++attempts}`,
              ),
              threadId,
              runId: lead.id,
            })
            .pipe(Effect.uninterruptible);
          return yield* flush(threadId);
        }
      }
      return yield* flushRun(threadId, lead.id);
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

  const expire = Effect.fn("FyiFlush.expire")(function* (threadId: ThreadId, runId: RunId) {
    yield* orchestrator
      .dispatch({
        type: "queued-run.cancel",
        commandId: CommandId.make(
          `server:fyi-expire:${encodeURIComponent(runId)}:${processStartMs}-${++attempts}`,
        ),
        threadId,
        runId,
        onlyIfExpired: true,
      })
      .pipe(
        Effect.uninterruptible,
        Effect.catch((cause) => Effect.logWarning("FYI expiry failed", { threadId, runId, cause })),
      );
  });

  // A refused flush waits for an eligibility change. Expiry must still run during a hold or turn.
  const flushWhenDue = Effect.fn("FyiFlush.flushWhenDue")(
    function* (threadId: ThreadId) {
      const { lead, busy, expiry, timed } = yield* pending(threadId);
      if (lead === undefined && expiry === undefined && !timed) {
        watched.delete(threadId);
        return;
      }
      watched.add(threadId);
      const now = DateTime.toEpochMillis(yield* DateTime.now);
      const waitUntil = (at: number) =>
        at > now ? Effect.sleep(Duration.millis(at - now)) : Effect.void;
      yield* Effect.all(
        [
          lead === undefined || busy
            ? Effect.void
            : waitUntil(DateTime.toEpochMillis(lead.inboxFlushAt)).pipe(
                Effect.andThen(flush(threadId)),
              ),
          expiry === undefined
            ? Effect.void
            : waitUntil(expiry.at).pipe(Effect.andThen(expire(threadId, expiry.runId))),
        ],
        { concurrency: "unbounded", discard: true },
      );
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catch((cause) => Effect.logWarning("timed FYI check failed", { threadId, cause })),
      ),
  );

  const start: FyiFlush["Service"]["start"] = Effect.fn("FyiFlush.start")(function* () {
    // Watch the earliest wake and expiry per thread; a recheck replaces it.
    const timers = yield* FiberMap.make<ThreadId>();
    const recheck = (threadId: ThreadId) => FiberMap.run(timers, threadId, flushWhenDue(threadId));
    // Timers live in memory; a restart rearms every thread still holding a timed FYI.
    const rearm = projections.getRecoveryThreadIds("timed-fyis").pipe(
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
    yield* forkParked(
      watchDomainEvents(orchestrator, { name: "timed FYI", catchUp: rearm }, (event) => {
        // A released timed FYI (a restored tool-boundary claim) can belong to a thread no longer
        // watched, since its claim hid the thread's last deadline.
        if (
          ((event.type === "run.created" || event.type === "run.updated") &&
            event.payload.inboxExpiresAt !== undefined &&
            isPassiveInboxRun(event.payload)) ||
          (event.type === "run.created" && event.payload.inboxFlushAt !== undefined) ||
          (event.type === "run.updated" &&
            isTimedInboxRun(event.payload) &&
            event.payload.queueHeld === false)
        ) {
          watched.add(event.threadId);
          return recheck(event.threadId);
        }
        return mayChangeEligibility(event) && watched.has(event.threadId)
          ? recheck(event.threadId)
          : Effect.void;
      }),
    );
  });

  return FyiFlush.of({
    start,
    nextDeadline,
    flush,
  });
});

export const layer = Layer.effect(FyiFlush, make);
