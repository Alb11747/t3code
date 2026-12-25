import { assert, describe, it } from "@effect/vitest";
import { MessageId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import type { ProjectionStoreV2Shape } from "../src/orchestration-v2/ProjectionStore.ts";
import { limitRecoveryCommand } from "../src/orchestration-v2/usageLimitRecovery.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";

const answerText = "Question?\nBlue";

/** The thread holds the answer once, whatever became of the turn that asked. */
const answeredOnce = (threadId: ReturnType<typeof Thread.ref>) =>
  Story.projection(threadId, (p) => {
    assert.equal(
      p.runtimeRequests.find((request) => request.id === "question")?.status,
      "resolved",
    );
    assert.lengthOf(
      p.messages.filter((message) => message.text === answerText),
      1,
    );
  });

const asking = (threadId: ReturnType<typeof Thread.ref>) => [
  Story.runningTurn(threadId, "ask"),
  Story.emit(
    Provider.userInputRequest(threadId, {
      id: "question",
      responseMode: "message",
      question: "Question?",
    }),
  ),
];

const answer = (threadId: ReturnType<typeof Thread.ref>) =>
  Story.when(Thread.respond(threadId, "question", { answers: { "question-1": "Blue" } }));

/** T3 restarts before the agent confirmed the answer, and the resumed turn runs. */
const restartWithUnreadAnswer = (threadId: ReturnType<typeof Thread.ref>) => [
  ...asking(threadId),
  answer(threadId),
  Story.call(Provider.steerTurn, { threadId, text: answerText }),
  Story.reconcile("startup", { abortInFlightCalls: true }),
  Story.resumeQueuedRuns(),
  Story.turnStarts(threadId, /^Continue where you left off/),
];

/** Every provider call is checked, so an answer sent to the agent twice fails the story. */
describe("Fork: a person's answer to an async question reaches the agent exactly once", () => {
  // Claude and Codex both report which steers the model read, so an unread one is sent again.
  const story = Story.make({
    name: "async-question",
    providers: { codex: { reportsSteerAcceptance: true } },
  });

  it.effect("wakes an idle thread", () => {
    const t = Thread.ref("answer-idle");
    return story(
      ...asking(t),
      Story.emit(Provider.turnCompleted(t)),
      Story.runs(t, ["completed"]),
      answer(t),
      Story.turnStarts(t, answerText),
      Story.emit(Provider.turnCompleted(t)),
      Story.runs(t, ["completed", "completed"]),
      answeredOnce(t),
    );
  });

  it.effect("starts the next turn when the asking turn ends while the answer is on its way", () => {
    const t = Thread.ref("answer-turn-end");
    return story(
      ...asking(t),
      answer(t),
      Story.call(Provider.steerTurn, { threadId: t, text: answerText }),
      Story.emit(Provider.turnCompleted(t)),
      Story.fail(Provider.steerTurn, Provider.steerError("turn already completed")),
      Story.turnStarts(t, answerText),
      Story.emit(Provider.turnCompleted(t)),
      Story.runs(t, ["completed", "completed"]),
      answeredOnce(t),
    );
  });

  it.effect("waits through a restart for its answer", () => {
    const t = Thread.ref("answer-after-restart");
    return story(
      ...asking(t),
      Story.emit(Provider.turnCompleted(t)),
      Story.reconcile("startup"),
      answer(t),
      Story.turnStarts(t, answerText),
      Story.emit(Provider.turnCompleted(t)),
      Story.reconcile("startup"),
      Story.runs(t, ["completed", "completed"]),
      answeredOnce(t),
    );
  });

  it.effect("sends an answer the agent has read no second time after a restart", () => {
    const t = Thread.ref("answer-read-before-restart");
    return story(
      ...asking(t),
      answer(t),
      Story.call(Provider.steerTurn, { threadId: t, text: answerText }),
      Story.succeed(Provider.steerTurn),
      Story.emit(Provider.steerUpdated(t, { status: "completed" })),
      Story.reconcile("startup"),
      Story.resumeQueuedRuns(),
      Story.turnStarts(t, /^Continue where you left off/),
      Story.emit(Provider.turnCompleted(t)),
      Story.runs(t, ["cancelled", "completed"]),
      answeredOnce(t),
    );
  });

  it.effect("survives a restart that hits before the agent confirmed the answer", () => {
    const t = Thread.ref("answer-lost-in-restart");
    return story(
      ...restartWithUnreadAnswer(t),
      Story.emit(Provider.turnCompleted(t)),
      // The text names its question, so an agent that did read it sees a repeat, no new approval.
      Story.turnStarts(t, answerText),
      Story.emit(Provider.turnCompleted(t)),
      answeredOnce(t),
    );
  });

  it.effect.each([
    // The limit itself keeps the queue waiting, so its messages carry no hold.
    { hold: "a usage limit", failure: "usage_limit" as const, waiting: "queued" as const },
    {
      hold: "a provider failure",
      failure: "transport_error" as const,
      waiting: "queued:held" as const,
    },
  ])("holds the unconfirmed answer behind $hold", ({ failure, waiting }) => {
    const t = Thread.ref(`answer-held-${failure}`);
    return story(
      ...restartWithUnreadAnswer(t),
      Story.emit(
        Provider.turnFailed(t, {
          message: "The turn failed",
          class: failure,
          ...(failure === "usage_limit" ? { resetInMs: 60 * 60_000 } : {}),
        }),
      ),
      Story.resumeQueuedRuns(),
      Story.runs(t, ["cancelled", waiting, "failed"]),
      answeredOnce(t),
    );
  });

  it.effect("sends no unconfirmed answer into a thread the user stopped", () => {
    const t = Thread.ref("answer-stopped");
    return story(
      ...asking(t),
      answer(t),
      Story.call(Provider.steerTurn, { threadId: t, text: answerText }),
      Story.when(Thread.stop(t)),
      Story.call(Provider.interruptTurn, { threadId: t }),
      Story.reconcile("startup", { abortInFlightCalls: true }),
      Story.resumeQueuedRuns(),
      // As for any steer, a notice repeats the text so the user can send it again.
      Story.projection(t, ({ runs, turnItems }) => {
        assert.lengthOf(runs, 1);
        const notice = turnItems.find((item) => item.title === "Steer delivery not confirmed");
        assert.include(notice?.type === "system_notice" ? notice.message : "", answerText);
      }),
      answeredOnce(t),
    );
  });
});

const t = Thread.ref("open-card");
const continueText = "Continue where you left off.";

/** The server's own store. The workers get only the threads its candidate queries list. */
let store: ProjectionStoreV2Shape;

/** What the usage-limit worker sends for the thread now: first the arm, after the reset the resume. */
const limitWorker = () => {
  const send = Thread.send(t, continueText);
  if (send.peerId !== undefined) return send;
  return {
    ...send,
    build: Effect.fnUntraced(function* (...[, threadId]: Parameters<typeof send.build>) {
      const now = yield* DateTime.now;
      const listed = yield* store
        .getLimitRecoveryCandidates({ now, autoResume: true, snooze: false })
        .pipe(Effect.orDie);
      const candidate = listed.find((thread) => thread.id === threadId);
      assert(candidate !== undefined, "the worker never sees the thread");
      const command = limitRecoveryCommand(candidate, true, DateTime.toEpochMillis(now));
      assert(command !== null, "the worker leaves the thread stopped");
      return command;
    }),
  };
};

/** The outage worker's call. It is no command, so a visit, which changes nothing here, carries it. */
const outageWorker = () => {
  const visit = Thread.visit(t);
  if (visit.peerId !== undefined) return visit;
  return {
    ...visit,
    build: Effect.fnUntraced(function* (...[ctx, threadId]: Parameters<typeof visit.build>) {
      const listed = yield* store
        .getOutageRecoveryCandidates(DateTime.subtract(yield* DateTime.now, { hours: 1 }))
        .pipe(Effect.orDie);
      const candidate = listed.find((thread) => thread.id === threadId);
      assert(candidate !== undefined, "the worker never sees the thread");
      const outcome = yield* ctx.orchestrator
        .resumeAfterOutage({
          threadId,
          runId: candidate.latestRunId,
          messageId: MessageId.make("outage-resume"),
        })
        .pipe(Effect.orDie);
      assert.equal(outcome, "resumed");
      return yield* visit.build(ctx, threadId);
    }),
  };
};

describe("Fork: an open async question keeps no thread stopped", () => {
  const story = Story.make({
    name: "async-question-resume",
    providers: { codex: { supportsResumeTurn: true } },
    wrapProjectionStore: (server) => (store = server),
  });

  it.effect.each([
    {
      after: "a usage limit resets",
      failure: "usage_limit" as const,
      resume: () => [
        Story.when(limitWorker()),
        Story.advance("1 hour"),
        Story.when(limitWorker()),
        ...Story.turnStarts(t),
      ],
    },
    {
      after: "a person continues a limited thread",
      failure: "usage_limit" as const,
      resume: () => [
        Story.when(Thread.continue(t)),
        Story.call(Provider.resumeTurn, { threadId: t }),
        Story.succeed(Provider.resumeTurn),
        Story.emit(Provider.turnRunning(t)),
      ],
    },
    {
      after: "the provider is reachable again",
      failure: "transport_error" as const,
      resume: () => [Story.when(outageWorker()), ...Story.turnStarts(t)],
    },
  ])("resumes when $after", ({ failure, resume }) =>
    story(
      ...asking(t),
      Story.emit(
        Provider.turnFailed(t, {
          message: "The turn failed",
          class: failure,
          ...(failure === "usage_limit" ? { resetInMs: 60 * 60_000 } : {}),
        }),
      ),
      ...resume(),
      Story.emit(Provider.turnCompleted(t)),
      Story.runs(t, ["failed", "completed"]),
      Story.projection(t, ({ runtimeRequests }) =>
        assert.deepEqual(
          runtimeRequests.map((request) => request.status),
          ["pending"],
        ),
      ),
    ),
  );
});
