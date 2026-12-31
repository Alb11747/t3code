import { assert, it } from "@effect/vitest";
import { CommandId, EventId, MessageId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";

import {
  ProjectionStoreReadError,
  type ProjectionStoreV2Shape,
} from "../src/orchestration-v2/ProjectionStore.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";

const t = Thread.ref("outage");
const mcp = { createdBy: "agent", creationSource: "mcp" } as const;
const server = { createdBy: "agent", creationSource: "server" } as const;
const offline = Story.emit(
  Provider.turnFailed(t, { class: "transport_error", message: "offline" }),
);
const completed = Story.emit(Provider.turnCompleted(t));
const continuation = "Continue where you left off.";
const notice = [Story.when(Thread.send(t, "notice", server)), Story.turnStarts(t, "notice")];
const queue = [
  Story.runningTurn(t, "first"),
  Story.when(Thread.queue(t, "human"), Thread.queue(t, "agent", mcp)),
];
const drain = [Story.turnStarts(t, "human"), completed, Story.turnStarts(t, /agent/), completed];

type Boundary =
  | "lost-reaction"
  | "steer"
  | "mixed"
  | "uncertain"
  | "reject"
  | "normal"
  | "rollback"
  | "startup"
  | "disabled"
  | "stop-start"
  | "cap";

// The worker has a successful probe. Use its real candidate query and stable message ID.
// A visit lets the story drive the private method before its effect worker runs.
function fixture(boundary: Boundary = "normal") {
  let db: ProjectionStoreV2Shape;
  let reject = false;
  const story = Story.make({
    name: "outage-" + boundary,
    providers: { claude: { driver: "claudeAgent" } },
    continueThreadsAfterServerUpdate: boundary !== "disabled",
    wrapProjectionStore: (store) => {
      db = store;
      return {
        ...store,
        // Startup does not replay historical terminal reactions. Hide the queue
        // from the async reactor only, leaving the transaction's own store intact.
        getHeldQueuedRuns:
          boundary === "lost-reaction" ? () => Effect.succeed([]) : store.getHeldQueuedRuns,
        getThreadRecords: Effect.fnUntraced(function* (threadId, fields, filter) {
          if (reject && filter?.recentCommandRuns !== undefined) {
            reject = false;
            return yield* new ProjectionStoreReadError({ threadId });
          }
          return yield* store.getThreadRecords(threadId, fields, filter);
        }),
      };
    },
  });
  const visit = Thread.visit(t);
  if (visit.peerId !== undefined) throw new Error("Expected local visit");
  const recover = Story.when({
    ...visit,
    build: Effect.fnUntraced(function* (...[ctx, id]: Parameters<typeof visit.build>) {
      const [failure] = yield* db
        .getOutageRecoveryCandidates(DateTime.subtract(yield* DateTime.now, { hours: 1 }))
        .pipe(Effect.orDie);
      assert(failure && failure.id === id);
      const messageId = MessageId.make(`outage-resume:${id}:${failure.latestRunId}`);
      const attempt = ctx.orchestrator.resumeAfterOutage({
        threadId: id,
        runId: failure.latestRunId,
        messageId,
      });
      const read = ctx.orchestrator.getThreadProjection(id).pipe(Effect.orDie);
      if (boundary === "steer") {
        // Persist a parked steer as it would be left by the interrupted turn.
        const held = (yield* read).runs.at(-1)!;
        assert(held.outageHeld);
        yield* db
          .apply({
            type: "run.updated",
            id: EventId.make("parked"),
            threadId: id,
            runId: held.id,
            occurredAt: yield* DateTime.now,
            payload: { ...held, deliveryIntent: "steer" },
          })
          .pipe(Effect.orDie);
      }
      if (boundary === "reject") {
        reject = true;
        assert.isTrue(yield* Effect.isFailure(attempt));
        assert.isFalse(reject);
      }
      if (boundary === "mixed" || boundary === "uncertain") {
        // A legacy projection is authoritative even if the event history suggests ownership.
        const held = (yield* read).runs.find((r) => r.queueHeld)!;
        yield* db
          .apply({
            type: "run.updated",
            id: EventId.make("legacy"),
            threadId: id,
            runId: held.id,
            occurredAt: yield* DateTime.now,
            payload: {
              ...held,
              outageHeld: undefined,
              ...(boundary === "uncertain" ? { deliveryUncertain: true as const } : {}),
            },
          })
          .pipe(Effect.orDie);
      }
      if (boundary === "rollback") {
        const { sql } = ctx;
        yield* sql`CREATE TEMP TRIGGER reject_start BEFORE INSERT ON orchestration_v2_effect_outbox
          WHEN NEW.effect_type = 'provider-turn.start'
          BEGIN SELECT RAISE(ABORT, 'reject start'); END`.pipe(Effect.orDie);
        assert.isTrue(yield* Effect.isFailure(attempt));
        yield* sql`DROP TRIGGER reject_start`.pipe(Effect.orDie);
        const p = yield* read;
        assert.isFalse(p.messages.some((m) => m.id === messageId));
        assert.lengthOf(
          p.runs.filter((r) => r.queueHeld && r.outageHeld),
          2,
        );
      }
      assert.equal(yield* attempt.pipe(Effect.orDie), "resumed");
      const run = (yield* read).runs.find((r) => r.userMessageId === messageId);
      assert(run && run.status === "starting");
      if (boundary === "stop-start") {
        yield* ctx.orchestrator
          .dispatch({ type: "thread.stop", threadId: id, commandId: CommandId.make("stop") })
          .pipe(Effect.orDie);
      }
      if (boundary === "cap") {
        // Record three claimed resends without actually handing the prompt to a provider.
        for (let i = 0; i < 3; i++) {
          yield* TestClock.adjust("1 second");
          yield* ctx.reconcileStartup;
          yield* ctx.sql`UPDATE orchestration_v2_effect_outbox SET attempt_count = 1
            WHERE command_id = ${"command:restart-resend:" + run.id}`.pipe(Effect.orDie);
        }
        yield* TestClock.adjust("1 second");
      }
      if (["startup", "cap", "disabled", "stop-start"].includes(boundary)) {
        yield* ctx.reconcileStartup;
        yield* ctx.orchestrator.resumeQueuedRuns.pipe(Effect.orDie);
      }
      assert.equal(yield* attempt.pipe(Effect.orDie), "skipped");
      const p = yield* read;
      assert.deepEqual(
        p.runs.filter((r) => r.userMessageId === messageId).map((r) => r.id),
        [run.id],
      );
      return yield* visit.build(ctx, id);
    }),
  });
  return { story, recover };
}

it.effect.each(["normal", "rollback", "reject", "startup"] as const)(
  "delivers once behind outage recovery (%s)",
  (boundary) => {
    const { story, recover } = fixture(boundary);
    return story(
      ...queue,
      offline,
      recover,
      Story.turnStarts(t, continuation),
      completed,
      ...drain,
    );
  },
);

it.effect.each(["disabled", "stop-start", "cap"] as const)(
  "keeps the queue behind an unsafe outage start (%s)",
  (boundary) => {
    const { story, recover } = fixture(boundary);
    return story(
      ...queue,
      offline,
      recover,
      Story.resumeQueuedRuns(),
      Story.projection(t, (p) => {
        assert.lengthOf(
          p.runs.filter((r) => r.status === "queued" && r.queueHeld && !r.outageHeld),
          2,
        );
        assert.isFalse(p.runs.some((r) => r.status === "starting"));
        if (boundary === "cap")
          assert.isTrue(p.turnItems.some((item) => item.title?.includes("repeated restarts")));
      }),
    );
  },
);

it.effect.each(["before", "after", "prior failure"] as const)(
  "a notice cannot release a previous hold (%s)",
  (when) => {
    const { story, recover } = fixture();
    return story(
      ...queue,
      ...(when === "before"
        ? [Story.when(Thread.stop(t)), Story.turnInterrupts(t)]
        : when === "after"
          ? [offline, Story.when(Thread.stop(t))]
          : [Story.emit(Provider.turnFailed(t, { message: "failed", class: "provider_error" }))]),
      ...notice,
      offline,
      recover,
      Story.turnStarts(t, continuation),
      completed,
      Story.projection(t, (p) =>
        assert.lengthOf(
          p.runs.filter((r) => r.status === "queued" && r.queueHeld && !r.outageHeld),
          2,
        ),
      ),
      Story.when(Thread.resumeQueue(t)),
      ...drain,
    );
  },
);

it.effect("keeps a late MCP message behind repeated outages", () => {
  const { story, recover } = fixture();
  return story(
    Story.runningTurn(t, "first"),
    Story.when(Thread.queue(t, "human")),
    offline,
    Story.when(Thread.queue(t, "agent", mcp)),
    recover,
    Story.turnStarts(t, continuation),
    offline,
    recover,
    Story.turnStarts(t, continuation),
    completed,
    ...drain,
  );
});

it.effect("a completed notice still releases unattended MCP work without a held person", () => {
  const { story, recover } = fixture();
  return story(
    Story.runningTurn(t, "first"),
    Story.when(Thread.queue(t, "agent", mcp)),
    Story.when(Thread.stop(t)),
    Story.turnInterrupts(t),
    ...notice,
    offline,
    recover,
    Story.turnStarts(t, continuation),
    completed,
    Story.turnStarts(t, /agent/),
    completed,
  );
});

it.effect.each(["outage", "stopped outage", "stopped"] as const)(
  "an idle card answer starts without releasing the queue (%s)",
  (mode) => {
    const { story, recover } = fixture();
    return story(
      ...queue,
      ...(mode === "outage"
        ? []
        : [Story.when(Thread.stop(t)), Story.turnInterrupts(t), ...notice]),
      Story.emit(
        Provider.userInputRequest(t, {
          id: "question",
          responseMode: "message",
          question: "Question?",
        }),
      ),
      mode === "stopped" ? completed : offline,
      Story.when(Thread.respond(t, "question", { answers: { "question-1": "Blue" } })),
      Story.turnStarts(t, /Blue/),
      completed,
      ...(mode === "outage"
        ? [...notice, offline, recover, Story.turnStarts(t, continuation), completed]
        : []),
      Story.projection(t, (p) => {
        const held = p.runs.filter((r) => r.status === "queued" && r.queueHeld);
        assert.lengthOf(held, 2);
        assert.isTrue(held.every((r) => !r.outageHeld));
      }),
      Story.when(Thread.resumeQueue(t)),
      ...drain,
    );
  },
);

it.effect("a failed server notice with no earlier hold recovers its own queue", () => {
  const { story, recover } = fixture();
  return story(
    Story.runningTurn(t, "first"),
    completed,
    ...notice,
    Story.when(Thread.queue(t, "human"), Thread.queue(t, "agent", mcp)),
    offline,
    recover,
    Story.turnStarts(t, continuation),
    completed,
    ...drain,
  );
});

it.effect.each(["mixed", "uncertain"] as const)("never replays a prior %s hold", (boundary) => {
  const { story, recover } = fixture(boundary);
  return story(
    ...queue,
    offline,
    recover,
    Story.turnStarts(t, continuation),
    completed,
    ...(boundary === "uncertain" ? [Story.turnStarts(t, /agent/), completed] : []),
    Story.projection(t, (p) => {
      const held = p.runs.filter((r) => r.status === "queued" && r.queueHeld);
      assert.lengthOf(held, boundary === "uncertain" ? 1 : 2);
      assert.equal(held[0]?.deliveryUncertain === true, boundary === "uncertain");
    }),
  );
});

it.effect("a held steer stays behind the outage continuation", () => {
  const { story, recover } = fixture("steer");
  return story(
    Story.runningTurn(t, "first"),
    Story.when(Thread.queue(t, "human")),
    offline,
    Story.when(Thread.queue(t, "steer", mcp)),
    recover,
    Story.turnStarts(t, continuation),
    Story.call(Provider.steerTurn, { threadId: t, text: /steer/ }),
    Story.succeed(Provider.steerTurn),
    completed,
    Story.turnStarts(t, "human"),
    completed,
  );
});

it.effect.each(["normal", "lost-reaction"] as const)(
  "a different failure takes over a queue already held by an outage (%s)",
  (mode) => {
    const { story, recover } = fixture(mode);
    return story(
      ...queue,
      offline,
      ...notice,
      Story.emit(Provider.turnFailed(t, { message: "refused", class: "provider_error" })),
      ...notice,
      offline,
      recover,
      Story.turnStarts(t, continuation),
      completed,
      Story.projection(t, (p) =>
        assert.lengthOf(
          p.runs.filter((r) => r.queueHeld && !r.outageHeld),
          2,
        ),
      ),
      Story.when(Thread.resumeQueue(t)),
      ...drain,
    );
  },
);

it.effect.each(["completed", "interrupted", "queued failure", "consecutive"] as const)(
  "limits automatic release to consecutive outages (%s)",
  (mode) => {
    const { story, recover } = fixture();
    const visit = Thread.visit(t);
    if (visit.peerId !== undefined) throw new Error("Expected local visit");
    const rejectWake = Story.when({
      ...visit,
      build: Effect.fnUntraced(function* (...[ctx, id]: Parameters<typeof visit.build>) {
        yield* ctx.sql`CREATE TEMP TRIGGER reject_wake BEFORE INSERT ON orchestration_v2_effect_outbox
          WHEN NEW.effect_type = 'provider-turn.start'
          BEGIN SELECT RAISE(ABORT, 'reject wake'); END`.pipe(Effect.orDie);
        return yield* visit.build(ctx, id);
      }),
    });
    const allowStart = Story.when({
      ...visit,
      build: Effect.fnUntraced(function* (...[ctx, id]: Parameters<typeof visit.build>) {
        yield* ctx.sql`DROP TRIGGER reject_wake`.pipe(Effect.orDie);
        return yield* visit.build(ctx, id);
      }),
    });
    return story(
      ...queue,
      ...(mode === "queued failure"
        ? [
            Story.when(
              Thread.queue(t, "wake", {
                createdBy: "agent",
                creationSource: "provider",
                notification: {
                  source: { kind: "background_task" },
                  outcome: "updated",
                  summary: "Updated",
                },
              }),
            ),
            rejectWake,
            offline,
            allowStart,
            Story.projection(t, (p) =>
              assert.lengthOf(
                p.runs.filter((r) => r.status === "failed"),
                2,
              ),
            ),
          ]
        : [
            offline,
            ...notice,
            mode === "completed"
              ? completed
              : mode === "interrupted"
                ? Story.emit(Provider.turnInterrupted(t))
                : offline,
          ]),
      Story.when(Thread.send(t, "notice", server)),
      // A failed wake can prepend context handoff text to this notice.
      Story.turnStarts(t, /notice$/),
      offline,
      recover,
      Story.turnStarts(t, continuation),
      completed,
      ...(mode === "consecutive"
        ? []
        : [
            Story.projection(t, (p) =>
              assert.lengthOf(
                p.runs.filter((r) => r.status === "queued" && r.queueHeld && !r.outageHeld),
                2,
              ),
            ),
            Story.when(Thread.resumeQueue(t)),
          ]),
      ...drain,
    );
  },
);
