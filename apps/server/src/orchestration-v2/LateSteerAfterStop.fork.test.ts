import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import type { ThreadId } from "@t3tools/contracts/baseSchemas";

import { Provider, Story, Thread } from "../../testkit/story/Story.ts";
import type { CommandBuilder } from "../../testkit/story/ThreadCommands.ts";

// rules.md#steer-delivery: Stop holds a late steer with the queue; it is never dropped, never
// restarts the thread, and reaches the provider once the user releases the hold.
// A story ends with a failure when any provider call is left unanswered, so a story that
// asserts every turn start also proves nothing restarted on its own.
describe("Fork: a late steer after Stop", () => {
  const story = Story.make({ name: "late-steer-after-stop" });

  // Ordinary work and a background notice are queued before the steer, so only steer priority
  // can put the steer first.
  const queueBeforeSteer = (t1: ThreadId) => [
    Story.runningTurn(t1, "first"),
    Story.when(Thread.queue(t1, "later")),
    Story.when(
      Thread.queue(t1, "background done", {
        createdBy: "agent",
        creationSource: "server",
        notification: {
          source: { kind: "command" },
          outcome: "completed",
          summary: "Background task completed",
        },
      }),
    ),
    Story.when(Thread.steer(t1, "redirect")),
    Story.call(Provider.steerTurn, { threadId: t1 }),
    Story.when(Thread.stop(t1)),
    Story.call(Provider.interruptTurn, { threadId: t1 }),
    Story.succeed(Provider.interruptTurn),
  ];

  const heldSteerIsDistinct = (t1: ThreadId) => [
    // No restart, everything stays held, and the steer keeps its own held run as a steer.
    Story.runs(t1, ["interrupted", "queued:held", "queued:held", "queued:held"]),
    Story.projection(t1, (p) => {
      const steers = p.runs.filter(
        (run) =>
          run.status === "queued" &&
          p.messages.find((message) => message.id === run.userMessageId)?.text === "redirect",
      );
      assert.equal(steers.length, 1);
      assert.equal(steers[0]?.deliveryIntent, "steer");
      assert.isTrue(steers[0]?.queueHeld);
      const others = p.runs.filter((run) => run.status === "queued" && run !== steers[0]);
      assert.isTrue(others.every((run) => run.deliveryIntent !== "steer"));
    }),
  ];

  // The steer runs first and once, then the releasing send ahead of the held messages. The notice
  // has its own lane, so it runs by its age: before the newer send.
  const steerThenSendThenQueue = (t1: ThreadId, queued: ReadonlyArray<string> = []) => [
    Story.turnStarts(t1, "redirect"),
    Story.emit(Provider.turnCompleted(t1)),
    Story.turnStarts(t1, /background done|Background task completed/),
    Story.emit(Provider.turnCompleted(t1)),
    Story.turnStarts(t1, "back"),
    Story.emit(Provider.turnCompleted(t1)),
    Story.turnStarts(t1, "later"),
    Story.emit(Provider.turnCompleted(t1)),
    ...queued.flatMap((text) => [
      Story.turnStarts(t1, text),
      Story.emit(Provider.turnCompleted(t1)),
    ]),
    Story.runs(t1, [
      "interrupted",
      ...Array.from({ length: 4 + queued.length }, () => "completed" as const),
    ]),
    Story.projection(t1, (p) => {
      const texts = p.runs.map(
        (run) => p.messages.find((message) => message.id === run.userMessageId)?.text,
      );
      assert.equal(texts.filter((text) => text === "redirect").length, 1);
    }),
  ];

  // The client's Queue button: an explicit queued turn, not a direct send.
  const explicitQueue = (t1: ThreadId, text: string): CommandBuilder => ({
    _tag: "CommandBuilder",
    label: `explicit queue ${JSON.stringify(text)}`,
    threadId: t1,
    build: (ctx, threadId) =>
      Effect.succeed({
        type: "message.dispatch",
        commandId: ctx.nextCommandId("queue"),
        threadId,
        messageId: ctx.nextMessageId("queue"),
        text,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
        explicitQueue: true,
        queueIntent: "queue",
      }),
  });

  it.effect("a steer that fails after Stop and completion is held, then runs first", () => {
    const t1 = Thread.ref("fork-steer-fails-after-stop");
    return story(
      ...queueBeforeSteer(t1),
      Story.emit(Provider.turnCompleted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerError("turn already completed")),
      ...heldSteerIsDistinct(t1),
      Story.when(Thread.send(t1, "back")),
      ...steerThenSendThenQueue(t1),
    );
  });

  it.effect("a steer declined after Stop is held instead of dropped, then runs first", () => {
    const t1 = Thread.ref("fork-steer-declined-after-stop");
    return story(
      ...queueBeforeSteer(t1),
      Story.emit(Provider.turnInterrupted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerDeclined()),
      ...heldSteerIsDistinct(t1),
      Story.when(Thread.send(t1, "back")),
      ...steerThenSendThenQueue(t1),
    );
  });

  it.effect.each([
    { release: "send", queued: true, resume: false },
    { release: "resume", queued: true, resume: true },
    { release: "send with no prior queue", queued: false, resume: false },
  ])(
    "a $release while Stop is in flight releases a later decline before any run starts",
    ({ queued, resume }) => {
      const t1 = Thread.ref(`fork-steer-stopping-${resume ? "resume" : queued ? "send" : "empty"}`);
      return story(
        Story.runningTurn(t1, "first"),
        ...(queued ? [Story.when(Thread.queue(t1, "later"))] : []),
        Story.when(Thread.steer(t1, "redirect")),
        Story.call(Provider.steerTurn, { threadId: t1 }),
        Story.when(Thread.stop(t1)),
        Story.call(Provider.interruptTurn, { threadId: t1 }),
        Story.when(resume ? Thread.resumeQueue(t1) : Thread.send(t1, "back")),
        Story.fail(Provider.steerTurn, Provider.steerDeclined()),
        Story.projection(t1, (p) => {
          const pending = p.runs.at(-1);
          assert.equal(pending?.deliveryIntent, "steer");
          assert.isNotTrue(pending?.queueHeld);
        }),
        Story.succeed(Provider.interruptTurn),
        Story.emit(Provider.turnInterrupted(t1)),
        Story.turnStarts(t1, "redirect"),
        Story.emit(Provider.turnCompleted(t1)),
        ...(queued ? [Story.turnStarts(t1, "later"), Story.emit(Provider.turnCompleted(t1))] : []),
        ...(!resume ? [Story.turnStarts(t1, "back"), Story.emit(Provider.turnCompleted(t1))] : []),
        Story.when(
          Thread.send(t1, "agent update", {
            createdBy: "agent",
            creationSource: "mcp",
            deliveryIntent: "auto",
          }),
        ),
        Story.turnStarts(t1, /agent update$/),
        Story.emit(Provider.turnCompleted(t1)),
        Story.runs(t1, [
          "interrupted",
          ...Array.from({ length: queued && !resume ? 4 : 3 }, () => "completed" as const),
        ]),
      );
    },
  );

  it.effect("starting C after Stop keeps both earlier wakes ahead of B", () => {
    const t1 = Thread.ref("fork-start-after-stop");
    const wake = (text: string) =>
      Thread.queue(t1, text, {
        createdBy: "agent",
        creationSource: "server",
        notification: { source: { kind: "command" }, outcome: "completed", summary: text },
      });
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.queue(t1, "X")),
      Story.when(wake("wake one")),
      Story.when(wake("wake two")),
      Story.when(Thread.queue(t1, "B")),
      Story.when(Thread.queue(t1, "C")),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "X"),
      Story.when(Thread.stop(t1)),
      Story.turnInterrupts(t1),
      // Starting C renumbers B to 2, while the wake lane keeps positions 2 and 3.
      Story.when(Thread.startQueued(t1, 3)),
      Story.turnStarts(t1, "C"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, /wake one/),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, /wake two/),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "B"),
      Story.emit(Provider.turnCompleted(t1)),
    );
  });

  it.effect("Stop holds a declined steer even when there was no earlier queue", () => {
    const t1 = Thread.ref("fork-steer-alone-after-stop");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.steer(t1, "redirect")),
      Story.call(Provider.steerTurn, { threadId: t1 }),
      Story.when(Thread.stop(t1)),
      Story.turnInterrupts(t1),
      Story.fail(Provider.steerTurn, Provider.steerDeclined()),
      Story.runs(t1, ["interrupted", "queued:held"]),
      Story.when(Thread.resumeQueue(t1)),
      Story.turnStarts(t1, "redirect"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["interrupted", "completed"]),
    );
  });

  // Queue reads must not credit the user with an agent's words after a requeue.
  it.effect("a declined steer an agent edited stays marked as not typed by the user", () => {
    const t1 = Thread.ref("fork-steer-agent-edited");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.queue(t1, "the user's words")),
      Story.when(Thread.editQueued(t1, 0, { text: "an agent's words", requestedBy: "agent" })),
      Story.when(Thread.promoteQueued(t1)),
      Story.call(Provider.steerTurn, { threadId: t1 }),
      Story.when(Thread.stop(t1)),
      Story.turnInterrupts(t1),
      Story.fail(Provider.steerTurn, Provider.steerDeclined()),
      Story.projection(t1, (p) => {
        const requeued = p.runs.find((run) => run.status === "queued");
        const message = p.messages.find((entry) => entry.id === requeued?.userMessageId);
        assert.equal(message?.text, "an agent's words");
        assert.equal(message?.createdBy, "user");
        assert.equal(message?.creationSource, "server");
      }),
      Story.when(Thread.resumeQueue(t1)),
      Story.turnStarts(t1, "an agent's words"),
      Story.emit(Provider.turnCompleted(t1)),
    );
  });

  it.effect(
    "a decline after the user returns delivers once without holding later MCP sends",
    () => {
      const t1 = Thread.ref("fork-steer-after-return");
      return story(
        Story.runningTurn(t1, "first"),
        Story.when(Thread.steer(t1, "redirect")),
        Story.call(Provider.steerTurn, { threadId: t1 }),
        Story.when(Thread.stop(t1)),
        Story.turnInterrupts(t1),
        Story.when(Thread.send(t1, "back")),
        Story.fail(Provider.steerTurn, Provider.steerDeclined()),
        Story.projection(t1, (p) => {
          const pending = p.runs.at(-1);
          assert.equal(pending?.deliveryIntent, "steer");
          assert.isNotTrue(pending?.queueHeld);
        }),
        Story.turnStarts(t1, "back"),
        // As soon as the new turn can accept input, the pending steer joins it.
        Story.call(Provider.steerTurn, { threadId: t1, text: "redirect" }),
        Story.succeed(Provider.steerTurn),
        Story.emit(Provider.turnCompleted(t1)),
        Story.when(
          Thread.send(t1, "agent update", {
            createdBy: "agent",
            creationSource: "mcp",
            deliveryIntent: "auto",
          }),
        ),
        Story.turnStarts(t1, /agent update$/),
        Story.emit(Provider.turnCompleted(t1)),
        Story.runs(t1, ["interrupted", "completed", "cancelled", "completed"]),
      );
    },
  );

  it.effect("reordering after release moves later before back", () => {
    const t1 = Thread.ref("fork-steer-release-reorder");
    const positions = (expected: string[]) =>
      Story.projection(t1, (p) => {
        const texts = p.runs
          .filter((run) => run.status === "queued")
          .toSorted((a, b) => (a.queuePosition ?? a.ordinal) - (b.queuePosition ?? b.ordinal))
          .map((run) => p.messages.find((message) => message.id === run.userMessageId)?.text);
        assert.deepEqual(texts, expected);
      });
    return story(
      ...queueBeforeSteer(t1),
      Story.emit(Provider.turnInterrupted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerDeclined()),
      ...heldSteerIsDistinct(t1),
      Story.when(Thread.send(t1, "back")),
      Story.turnStarts(t1, "redirect"),
      positions(["back", "later", "background done"]),
      // Story indexes queued runs in queue-position order: back, later, notice.
      Story.when(Thread.reorderQueued(t1, 1, 0)),
      positions(["background done", "later", "back"]),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "later"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, /background done|Background task completed/),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "back"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["interrupted", "completed", "completed", "completed", "completed"]),
    );
  });

  it.effect("resuming the queue delivers a held steer first", () => {
    const t1 = Thread.ref("fork-steer-held-resume");
    return story(
      ...queueBeforeSteer(t1),
      Story.emit(Provider.turnInterrupted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerDeclined()),
      ...heldSteerIsDistinct(t1),
      Story.when(Thread.resumeQueue(t1)),
      Story.turnStarts(t1, "redirect"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "later"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, /background done|Background task completed/),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["interrupted", "completed", "completed", "completed"]),
    );
  });

  it.effect("a held steer stays a steer across a server restart and runs first", () => {
    const t1 = Thread.ref("fork-steer-held-restart");
    return story(
      ...queueBeforeSteer(t1),
      Story.emit(Provider.turnCompleted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerError("turn already completed")),
      ...heldSteerIsDistinct(t1),
      // Startup recovery keeps the Stop hold and the steer's identity; nothing starts.
      Story.reconcile("startup"),
      Story.resumeQueuedRuns(),
      ...heldSteerIsDistinct(t1),
      Story.when(Thread.send(t1, "back")),
      ...steerThenSendThenQueue(t1),
    );
  });

  // Today a client Queue on a stopped idle thread releases the hold like a send. With a held
  // steer it gets no priority: the steer runs first and the queued message keeps its place.
  it.effect("an explicit Queue that releases a held steer keeps its normal queue place", () => {
    const t1 = Thread.ref("fork-steer-held-explicit-queue");
    return story(
      ...queueBeforeSteer(t1),
      Story.emit(Provider.turnInterrupted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerDeclined()),
      ...heldSteerIsDistinct(t1),
      Story.when(explicitQueue(t1, "queued note")),
      Story.projection(t1, (p) => {
        const note = p.runs.find(
          (run) =>
            p.messages.find((message) => message.id === run.userMessageId)?.text === "queued note",
        );
        assert.isDefined(note);
        assert.isUndefined(note?.deliveryIntent);
      }),
      Story.turnStarts(t1, "redirect"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "later"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, /background done|Background task completed/),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "queued note"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["interrupted", "completed", "completed", "completed", "completed"]),
    );
  });

  it.effect("a steer sent while Stop is in flight is rejected with its reason", () => {
    const t1 = Thread.ref("fork-steer-during-stop");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.queue(t1, "later")),
      Story.when(Thread.stop(t1)),
      Story.call(Provider.interruptTurn, { threadId: t1 }),
      Story.when(Thread.steer(t1, "too late")),
      Story.rejected("OrchestratorDispatchError", /is stopping and cannot be steered/),
      Story.succeed(Provider.interruptTurn),
      Story.emit(Provider.turnInterrupted(t1)),

      // Nothing restarted and the queue stays held.
      Story.runs(t1, ["interrupted", "queued:held"]),
      Story.projection(t1, (p) => {
        assert.isFalse(p.messages.some((message) => message.text === "too late"));
      }),
    );
  });

  it.effect("an agent's steer sent after Stop waits held and is delivered once", () => {
    const t1 = Thread.ref("fork-agent-steer-after-stop");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.queue(t1, "later")),
      Story.when(Thread.stop(t1)),
      Story.turnInterrupts(t1),
      Story.runs(t1, ["interrupted", "queued:held"]),

      Story.when(
        Thread.send(t1, "agent update", {
          createdBy: "agent",
          creationSource: "mcp",
          deliveryIntent: "auto",
        }),
      ),
      Story.runs(t1, ["interrupted", "queued:held", "queued:held"]),

      Story.when(Thread.send(t1, "back")),
      Story.turnStarts(t1, "back"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "later"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, /agent update$/),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["interrupted", "completed", "completed", "completed"]),
    );
  });
});
