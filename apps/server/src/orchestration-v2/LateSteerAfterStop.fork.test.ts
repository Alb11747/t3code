import { assert, describe, it } from "@effect/vitest";

import { Provider, Story, Thread } from "./story/Story.ts";

// rules.md#steer-delivery: Stop holds a late steer with the queue; it is never dropped, never
// restarts the thread, and reaches the provider once the user releases the hold.
// A story ends with a failure when any provider call is left unanswered, so a story that
// asserts every turn start also proves nothing restarted on its own.
describe("Fork: a late steer after Stop", () => {
  const story = Story.make({ name: "late-steer-after-stop" });

  it.effect("a steer sent before Stop that fails after Stop and completion stays held", () => {
    const t1 = Thread.ref("fork-steer-fails-after-stop");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.queue(t1, "later")),
      Story.when(Thread.steer(t1, "redirect")),
      Story.call(Provider.steerTurn, { threadId: t1 }),
      Story.when(Thread.stop(t1)),
      Story.call(Provider.interruptTurn, { threadId: t1 }),
      Story.succeed(Provider.interruptTurn),
      Story.emit(Provider.turnCompleted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerError("turn already completed")),

      // No restart, the queue stays held, and the steer keeps its own held run.
      Story.runs(t1, ["interrupted", "queued:held", "queued:held"]),
      Story.projection(t1, (p) => {
        const held = p.runs.filter((run) => run.status === "queued");
        const texts = held.map(
          (run) => p.messages.find((message) => message.id === run.userMessageId)?.text,
        );
        assert.sameMembers(texts, ["later", "redirect"]);
      }),

      // The user returns: their message runs, then each held message exactly once, in place.
      Story.when(Thread.send(t1, "back")),
      Story.turnStarts(t1, "back"),
      Story.emit(Provider.turnCompleted(t1)),
      // The steer keeps its place behind the message queued before it was sent.
      Story.turnStarts(t1, "later"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "redirect"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["interrupted", "completed", "completed", "completed"]),
    );
  });

  it.effect("a steer declined after Stop stays held instead of being dropped", () => {
    const t1 = Thread.ref("fork-steer-declined-after-stop");
    return story(
      Story.runningTurn(t1, "first"),
      Story.when(Thread.queue(t1, "later")),
      Story.when(Thread.steer(t1, "redirect")),
      Story.call(Provider.steerTurn, { threadId: t1 }),
      Story.when(Thread.stop(t1)),
      Story.call(Provider.interruptTurn, { threadId: t1 }),
      Story.succeed(Provider.interruptTurn),
      Story.emit(Provider.turnInterrupted(t1)),
      Story.fail(Provider.steerTurn, Provider.steerDeclined()),
      Story.runs(t1, ["interrupted", "queued:held", "queued:held"]),

      Story.when(Thread.send(t1, "back")),
      Story.turnStarts(t1, "back"),
      Story.emit(Provider.turnCompleted(t1)),
      // The steer keeps its place behind the message queued before it was sent.
      Story.turnStarts(t1, "later"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.turnStarts(t1, "redirect"),
      Story.emit(Provider.turnCompleted(t1)),
      Story.runs(t1, ["interrupted", "completed", "completed", "completed"]),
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
