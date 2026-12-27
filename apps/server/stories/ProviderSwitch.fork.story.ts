import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { CommandId, ScheduledTaskId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";

import type { ProviderEventBuilder } from "../testkit/story/ProviderEvents.ts";
import { type CommandBuilder, projectionOf } from "../testkit/story/ThreadCommands.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";

const codexModel = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const claudeModel = { instanceId: ProviderInstanceId.make("claude"), model: "claude-sonnet-4-6" };
const daily = {
  freshContext: true,
  scheduledTaskId: ScheduledTaskId.make("task:daily"),
} as const;

const story = Story.make({
  name: "scheduled-side-conversation",
  defaultModel: codexModel,
  providers: { codex: { driver: "codex" }, claude: { driver: "claudeAgent" } },
});
const { codex, claude } = story.providers;

const ordered = (p: OrchestrationV2ThreadProjection) =>
  p.runs.toSorted((left, right) => left.ordinal - right.ordinal);
const handoffsTo = (p: OrchestrationV2ThreadProjection, index: number) =>
  p.contextHandoffs.filter((handoff) => handoff.targetRunId === ordered(p)[index]?.id);

/** A Codex conversation, moved to Claude, with one finished fresh-session schedule run there. */
const movedThenScheduled = (t: ThreadId) =>
  [
    Story.runningTurn(t, "plan the release"),
    Story.emit(Provider.assistantMessage(t, "CODEX_PLAN")),
    Story.emit(Provider.turnCompleted(t)),
    Story.when(Thread.switchProvider(t, claudeModel)),
    Story.when(Thread.send(t, "daily check", daily)),
    Story.call(codex.unloadThread, { threadId: t }),
    Story.succeed(codex.unloadThread),
    Story.turnStarts(t, /daily check/, { provider: claude }),
    Story.emit(Provider.assistantMessage(t, "DAILY_OK")),
    Story.emit(Provider.turnCompleted(t)),
  ] as const;

/** A question card with text; the harness's own has none, and an answer needs one. */
const asks = (t: ThreadId): ProviderEventBuilder => {
  const request = Provider.userInputRequest(t, { id: "ask", responseMode: "message" });
  const questions = [{ id: "q", header: "Clean up", question: "Delete these?", options: [] }];
  return {
    ...request,
    build: (turn, ctx) =>
      Effect.map(request.build(turn, ctx), (built) => ({
        ...built,
        events: built.events.map((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "user_input_request"
            ? { ...event, turnItem: { ...event.turnItem, questions } }
            : event,
        ),
      })),
  };
};

/** What the server dispatches when a provider reports that a steer was never read. */
const returnsUnreadAnswer = (t: ThreadId): CommandBuilder => ({
  _tag: "CommandBuilder",
  label: "the unread answer returns",
  threadId: t,
  build: Effect.fnUntraced(function* (ctx, threadId) {
    const { messages } = yield* projectionOf(ctx.orchestrator, threadId);
    const answer = messages.find((message) => message.id === "async-answer:ask");
    assert.isNotNull(answer?.runId ?? null);
    return {
      type: "message.dispatch",
      commandId: CommandId.make("command:unread-answer"),
      threadId,
      messageId: answer!.id,
      steerFollowUpOfRunId: answer!.runId!,
      text: answer!.text,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: answer!.createdBy,
      creationSource: answer!.creationSource,
    };
  }),
});

describe("Spec: Ordinary messages after a fresh-session schedule run on another provider", () => {
  it.effect("hands the main conversation over once and keeps continuing it", () => {
    const t = Thread.ref("scheduled-after-move");
    return story(
      ...movedThenScheduled(t),
      Story.when(Thread.send(t, "first reply")),
      Story.turnStarts(t, /CODEX_PLAN[\s\S]*first reply/, { provider: claude }),
      Story.emit(Provider.assistantMessage(t, "CLAUDE_ONE")),
      Story.emit(Provider.turnCompleted(t)),

      Story.when(Thread.send(t, "second reply")),
      Story.turnStarts(t, "second reply", { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "third reply")),
      Story.turnStarts(t, "third reply", { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),

      Story.when(Thread.send(t, "daily check again", daily)),
      Story.turnStarts(t, /daily check again/, { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "after the next daily run")),
      Story.turnStarts(t, /after the next daily run$/, { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, (p) => {
        const runs = ordered(p);
        const main = runs[2]?.providerThreadId;
        assert.notEqual(main, runs[0]?.providerThreadId);
        assert.notEqual(main, runs[1]?.providerThreadId);
        assert.deepEqual(
          [runs[3], runs[4], runs[6]].map((run) => run?.providerThreadId),
          [main, main, main],
        );
        assert.lengthOf(handoffsTo(p, 2), 1);
        assert.lengthOf(p.contextHandoffs, 1);
      }),
    );
  });

  it.effect("hands turns on the other provider back when the thread returns", () => {
    const t = Thread.ref("scheduled-then-return");
    return story(
      ...movedThenScheduled(t),
      Story.when(Thread.send(t, "pick a test")),
      Story.turnStarts(t, /CODEX_PLAN[\s\S]*pick a test/, { provider: claude }),
      Story.emit(Provider.assistantMessage(t, "CLAUDE_PICK")),
      Story.emit(Provider.turnCompleted(t)),

      Story.when(Thread.switchProvider(t, codexModel)),
      Story.when(Thread.send(t, "run it")),
      Story.call(claude.unloadThread, { threadId: t }),
      Story.succeed(claude.unloadThread),
      Story.call(claude.unloadThread, { threadId: t }),
      Story.succeed(claude.unloadThread),
      Story.turnStarts(t, /CLAUDE_PICK[\s\S]*run it/, { provider: codex }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, (p) => {
        const runs = ordered(p);
        assert.equal(runs[3]?.providerThreadId, runs[0]?.providerThreadId);
      }),
    );
  });

  it.effect.each([
    { model: "its own", modelSelection: claudeModel },
    { model: "the thread's", modelSelection: undefined },
  ])("queues behind the schedule run into the main conversation on $model model", (scenario) => {
    const t = Thread.ref("queued-behind-schedule");
    const options =
      scenario.modelSelection === undefined ? {} : { modelSelection: scenario.modelSelection };
    return story(
      Story.runningTurn(t, "plan the release"),
      Story.emit(Provider.assistantMessage(t, "CODEX_PLAN")),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.switchProvider(t, claudeModel)),
      Story.when(Thread.send(t, "daily check", daily)),
      Story.call(codex.unloadThread, { threadId: t }),
      Story.succeed(codex.unloadThread),
      Story.turnStarts(t, /daily check/, { provider: claude }),
      Story.when(Thread.queue(t, "queued reply", options)),
      Story.when(Thread.queue(t, "second queued reply", options)),
      Story.emit(Provider.turnCompleted(t)),

      Story.turnStarts(t, /CODEX_PLAN[\s\S]*queued reply/, { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.turnStarts(t, "second queued reply", { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, (p) => {
        const runs = ordered(p);
        assert.notEqual(runs[2]?.providerThreadId, runs[1]?.providerThreadId);
        assert.equal(runs[3]?.providerThreadId, runs[2]?.providerThreadId);
        assert.lengthOf(p.contextHandoffs, 1);
      }),
    );
  });

  it.effect("steers onto the other provider without entering the schedule's session", () => {
    const t = Thread.ref("steered-after-schedule");
    return story(
      ...movedThenScheduled(t),
      Story.when(Thread.switchProvider(t, codexModel)),
      Story.when(Thread.send(t, "back on codex")),
      Story.call(claude.unloadThread, { threadId: t }),
      Story.succeed(claude.unloadThread),
      Story.turnStarts(t, /back on codex/, { provider: codex }),
      Story.when(Thread.steer(t, "finish on claude", { modelSelection: claudeModel })),
      Story.call(codex.interruptTurn, { threadId: t }),
      Story.succeed(codex.interruptTurn),
      Story.emit(Provider.turnInterrupted(t)),
      Story.call(codex.unloadThread, { threadId: t }),
      Story.succeed(codex.unloadThread),
      Story.turnStarts(t, /CODEX_PLAN[\s\S]*finish on claude/, { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "after the steer")),
      Story.turnStarts(t, "after the steer", { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, (p) => {
        const runs = ordered(p);
        assert.notEqual(runs[2]?.providerThreadId, runs[1]?.providerThreadId);
        assert.equal(runs[3]?.providerThreadId, runs[2]?.providerThreadId);
      }),
    );
  });

  it.effect("continues the main conversation without a handoff on the schedule's provider", () => {
    const t = Thread.ref("scheduled-same-provider");
    return story(
      Story.runningTurn(t, "plan the release"),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "daily check", daily)),
      Story.turnStarts(t, /daily check/, { provider: codex }),
      Story.when(Thread.queue(t, "queued reply")),
      Story.emit(Provider.turnCompleted(t)),
      Story.turnStarts(t, "queued reply", { provider: codex }),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "direct reply")),
      Story.turnStarts(t, "direct reply", { provider: codex }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, (p) => {
        const runs = ordered(p);
        assert.equal(runs[2]?.providerThreadId, runs[0]?.providerThreadId);
        assert.equal(runs[3]?.providerThreadId, runs[0]?.providerThreadId);
        assert.lengthOf(p.contextHandoffs, 0);
      }),
    );
  });

  it.effect.each(["immediate", "queued"] as const)(
    "returns to the main conversation while the schedule's work still runs: %s",
    (path) => {
      const main = { instanceId: ProviderInstanceId.make("main"), model: "claude-sonnet-4-6" };
      const side = { ...main, instanceId: ProviderInstanceId.make("side") };
      // Two accounts of one provider that share native history, as Claude accounts do.
      const account = {
        driver: "claudeAgent",
        continuationKey: "claude:shared",
        capabilities: { sessions: { supportsMultipleProviderThreadsPerSession: false } },
      } as const;
      const story = Story.make({
        name: "busy-side-conversation",
        defaultModel: main,
        providers: {
          main: account,
          side: { ...account, hasPendingBackgroundWork: Effect.succeed(true) },
        },
      });
      const t = Thread.ref(`busy-side-${path}`);
      const back = { modelSelection: main };
      return story(
        Story.runningTurn(t, "plan the release"),
        Story.emit(Provider.turnCompleted(t)),
        Story.when(Thread.send(t, "daily check", { ...daily, modelSelection: side })),
        Story.turnStarts(t, /daily check/, { provider: story.providers.side }),
        Story.emit(Provider.assistantMessage(t, "DAILY_OK")),
        ...(path === "queued" ? [Story.when(Thread.queue(t, "next reply", back))] : []),
        Story.emit(Provider.turnCompleted(t)),
        ...(path === "immediate" ? [Story.when(Thread.send(t, "next reply", back))] : []),
        Story.turnStarts(t, /DAILY_OK[\s\S]*next reply/, { provider: story.providers.main }),
        Story.emit(Provider.turnCompleted(t)),
        Story.projection(t, (p) => {
          const runs = ordered(p);
          assert.equal(runs[2]?.providerThreadId, runs[0]?.providerThreadId);
        }),
      );
    },
  );
});

describe("Spec: A thread whose only sessions came from fresh-session schedule runs", () => {
  const launchedBySchedule = (t: ThreadId, first: { freshContext?: boolean } = daily) =>
    [
      Story.when(Thread.create(t)),
      Story.when(Thread.send(t, "daily one", { ...first, scheduledTaskId: daily.scheduledTaskId })),
      Story.turnStarts(t, /daily one/, { provider: codex }),
      Story.emit(Provider.turnCompleted(t)),
    ] as const;
  const chattedAfterSchedule = (t: ThreadId) =>
    [
      ...launchedBySchedule(t),
      Story.when(Thread.send(t, "ok")),
      Story.turnStarts(t, "ok", { provider: codex }),
      Story.emit(Provider.assistantMessage(t, "COLOR_NOTED")),
    ] as const;

  it.effect.each([
    { path: "sent after it", end: Provider.turnCompleted, queued: false },
    { path: "queued behind it", end: Provider.turnCompleted, queued: true },
    { path: "sent after the chat was stopped", end: Provider.turnInterrupted, queued: false },
  ])("continues the latest schedule for a message $path", ({ end, queued }) => {
    const t = Thread.ref("only-scheduled");
    return story(
      ...chattedAfterSchedule(t),
      Story.emit(end(t)),
      Story.when(Thread.send(t, "daily two", daily)),
      Story.turnStarts(t, /daily two/, { provider: codex }),
      ...(queued ? [Story.when(Thread.queue(t, "ack"))] : []),
      Story.emit(Provider.turnCompleted(t)),
      ...(queued ? [] : [Story.when(Thread.send(t, "ack"))]),
      Story.turnStarts(t, /t3_thread_read[\s\S]*ack$/, { provider: codex }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, (p) => {
        const runs = ordered(p);
        assert.equal(runs[1]?.providerThreadId, runs[0]?.providerThreadId);
        assert.notEqual(runs[2]?.providerThreadId, runs[0]?.providerThreadId);
        assert.equal(runs[3]?.providerThreadId, runs[2]?.providerThreadId);
        assert.lengthOf(p.contextHandoffs, 0);
      }),
    );
  });

  it.effect.each([
    { launch: "a fresh-session run", first: { freshContext: true } },
    { launch: "the run that launched the thread", first: {} },
  ])("answers the latest run until a person writes, after $launch", ({ first }) => {
    const t = Thread.ref("only-scheduled-reports");
    const turn = (text: string, options: Parameters<typeof Thread.send>[2] = {}) => [
      Story.when(Thread.queue(t, text, options)),
      Story.turnStarts(t, new RegExp(text), { provider: codex }),
      Story.emit(Provider.turnCompleted(t)),
    ];
    const wake = {
      createdBy: "agent",
      creationSource: "server",
      notification: {
        source: { kind: "background_task" },
        outcome: "completed",
        summary: "Background work finished",
      },
    } as const;
    const report = { createdBy: "agent", creationSource: "mcp" } as const;
    return story(
      ...launchedBySchedule(t, first),
      ...(first.freshContext
        ? [...turn("background work finished", wake), ...turn("worker one is done", report)]
        : []),
      ...turn("daily two", daily),
      ...turn("worker two is done", report),
      ...turn("about that run"),
      ...turn("daily three", daily),
      ...turn("and one more thing"),
      Story.projection(t, (p) => {
        const ran = (text: string) => {
          const message = p.messages.find((candidate) => candidate.text === text);
          return p.runs.find((run) => run.userMessageId === message?.id)?.providerThreadId;
        };
        const second = ran("daily two");
        assert.isDefined(second);
        assert.notEqual(second, ran("daily one"));
        assert.notEqual(second, ran("daily three"));
        assert.deepEqual(["worker two is done", "about that run", "and one more thing"].map(ran), [
          second,
          second,
          ran("daily three"),
        ]);
        if (first.freshContext) {
          assert.equal(ran("worker one is done"), ran("daily one"));
        }
      }),
    );
  });

  it.effect.each([
    { target: "the chat's provider", model: codexModel, provider: codex },
    { target: "the next run's provider", model: claudeModel, provider: claude },
  ])("answers the newest schedule for a message on $target", ({ model, provider }) => {
    const t = Thread.ref("only-scheduled-elsewhere");
    const returns = provider === codex;
    return story(
      ...chattedAfterSchedule(t),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.switchProvider(t, claudeModel)),
      Story.when(Thread.send(t, "daily two", daily)),
      Story.call(codex.unloadThread, { threadId: t }),
      Story.succeed(codex.unloadThread),
      Story.turnStarts(t, /daily two/, { provider: claude }),
      Story.emit(Provider.assistantMessage(t, "DAILY_TWO_OK")),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "ack", { modelSelection: model })),
      ...(returns
        ? [Story.call(claude.unloadThread, { threadId: t }), Story.succeed(claude.unloadThread)]
        : []),
      Story.turnStarts(t, returns ? /DAILY_TWO_OK[\s\S]*ack/ : /t3_thread_read[\s\S]*ack$/, {
        provider,
      }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, (p) => {
        const runs = ordered(p);
        assert.equal(runs[3]?.providerThreadId === runs[0]?.providerThreadId, returns);
        assert.equal(runs[3]?.providerThreadId === runs[2]?.providerThreadId, !returns);
        assert.lengthOf(handoffsTo(p, 3), returns ? 1 : 0);
        if (returns) {
          const row = p.turnItems.find((item) => item.type === "handoff");
          assert.deepEqual(row?.fromModelSelections, [claudeModel]);
        }
      }),
    );
  });

  it.effect.each([{ asker: "the chat" }, { asker: "the last run" }])(
    "brings a scheduled report with an answer only when that run asked: $asker",
    ({ asker }) => {
      const t = Thread.ref("answer-after-report");
      const chatAsked = asker === "the chat";
      return story(
        Story.runningTurn(t, "plan the release"),
        ...(chatAsked ? [Story.emit(asks(t))] : []),
        Story.emit(Provider.turnCompleted(t)),
        Story.when(Thread.send(t, "daily check", daily)),
        Story.turnStarts(t, /daily check/),
        ...(chatAsked ? [] : [Story.emit(asks(t))]),
        Story.emit(Provider.assistantMessage(t, "DAILY_REPORT")),
        Story.emit(Provider.turnCompleted(t)),
        // The asking session is on Codex, so on Claude its answer goes to the conversation.
        ...(chatAsked ? [] : [Story.when(Thread.switchProvider(t, claudeModel))]),
        Story.when(Thread.respond(t, "ask", { answers: { q: "Yes" } })),
        ...(chatAsked
          ? [Story.turnStarts(t, "Delete these?\nYes")]
          : [
              Story.call(codex.unloadThread, { threadId: t }),
              Story.succeed(codex.unloadThread),
              Story.call(codex.unloadThread, { threadId: t }),
              Story.succeed(codex.unloadThread),
              Story.turnStarts(
                t,
                /separate scheduled run[\s\S]*DAILY_REPORT[\s\S]*Delete these\?\nYes$/,
                { provider: claude },
              ),
            ]),
      );
    },
  );

  it.effect.each([
    { asker: "a schedule", running: "the chat's compaction" },
    { asker: "the chat", running: "a schedule" },
  ])("an answer to $asker waits while $running runs", ({ asker }) => {
    const t = Thread.ref("answer-waits");
    const chatAsked = asker === "the chat";
    return story(
      Story.runningTurn(t, "plan the release"),
      ...(chatAsked ? [Story.emit(asks(t))] : []),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "daily check", daily)),
      Story.turnStarts(t, /daily check/),
      ...(chatAsked
        ? [
            Story.when(Thread.respond(t, "ask", { answers: { q: "Yes" } })),
            Story.emit(Provider.turnCompleted(t)),
          ]
        : [
            Story.emit(asks(t)),
            Story.emit(Provider.turnCompleted(t)),
            Story.when(Thread.send(t, "/compact")),
            Story.call(Provider.compactThread, { threadId: t }),
            Story.succeed(Provider.compactThread),
            Story.emit(Provider.turnRunning(t)),
            Story.when(Thread.queue(t, "keep planning")),
            Story.when(Thread.respond(t, "ask", { answers: { q: "Yes" } })),
            Story.emit(Provider.turnCompleted(t)),
            // Once the compaction ends, a waiting steer would join this turn.
            Story.turnStarts(t, /keep planning$/),
            Story.emit(Provider.turnCompleted(t)),
          ]),
      Story.turnStarts(t, /Delete these\?\nYes$/),
      Story.projection(t, (p) => {
        const runs = ordered(p);
        assert.equal(runs.at(-1)?.providerThreadId, runs[chatAsked ? 0 : 1]?.providerThreadId);
      }),
    );
  });

  it.effect.each(["message", "report"])(
    "does not call the chat a scheduled run when it moves to another provider after a %s",
    (last) => {
      const t = Thread.ref("only-scheduled-chat-moves");
      return story(
        ...chattedAfterSchedule(t),
        Story.emit(Provider.turnCompleted(t)),
        ...(last === "message"
          ? []
          : [
              Story.when(
                Thread.send(t, "worker is done", { createdBy: "agent", creationSource: "mcp" }),
              ),
              Story.turnStarts(t, /worker is done/),
              Story.emit(Provider.assistantMessage(t, "WORKER_NOTED")),
              Story.emit(Provider.turnCompleted(t)),
            ]),
        Story.when(Thread.switchProvider(t, claudeModel)),
        Story.when(Thread.send(t, "move on")),
        Story.call(codex.unloadThread, { threadId: t }),
        Story.succeed(codex.unloadThread),
        Story.turnStarts(t, /^(?![\s\S]*separate scheduled run)[\s\S]*COLOR_NOTED[\s\S]*move on$/, {
          provider: claude,
        }),
      );
    },
  );

  it.effect(
    "still quotes the reply to an answer when a fork is merged back before the next message",
    () => {
      const t = Thread.ref("reply-before-merge-back");
      const side = Thread.ref("merged-back");
      return story(
        Story.runningTurn(t, "plan the release"),
        Story.emit(Provider.turnCompleted(t)),
        Story.when(Thread.send(t, "daily check", daily)),
        Story.turnStarts(t, /daily check/),
        Story.emit(asks(t)),
        Story.emit(Provider.turnCompleted(t)),
        Story.when(Thread.respond(t, "ask", { answers: { q: "Yes" } })),
        Story.turnStarts(t, /Yes$/),
        Story.emit(Provider.assistantMessage(t, "DELETE_B_TOO?")),
        Story.emit(Provider.turnCompleted(t)),
        Story.when(Thread.fork(t, side)),
        // As many runs as the thread has, so the fork's run numbers include the reply's.
        ...[1, 2, 3].flatMap((run) => [
          Story.when(Thread.send(side, `side work ${run}`)),
          ...(run === 1
            ? [Story.call(codex.forkThread, { threadId: side }), Story.succeed(codex.forkThread)]
            : []),
          Story.turnStarts(side, /side work/),
          Story.emit(Provider.assistantMessage(side, `SIDE_${run}`)),
          Story.emit(Provider.turnCompleted(side)),
        ]),
        Story.when(Thread.mergeBack(side, t)),
        Story.when(Thread.send(t, "yes")),
        Story.turnStarts(t, /separate scheduled run[\s\S]*DELETE_B_TOO\?[\s\S]*yes$/),
      );
    },
  );

  it.effect("a stopped answer waits for its session when the queue resumes in another run", () => {
    const t = Thread.ref("stopped-answer-waits");
    return story(
      Story.runningTurn(t, "plan the release"),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "daily check", daily)),
      Story.turnStarts(t, /daily check/),
      Story.emit(asks(t)),
      Story.when(Thread.respond(t, "ask", { answers: { q: "Yes" } })),
      Story.when(Thread.stop(t)),
      Story.call(Provider.interruptTurn, { threadId: t }),
      Story.succeed(Provider.interruptTurn),
      Story.call(Provider.steerTurn, { threadId: t }),
      Story.succeed(Provider.steerTurn),
      Story.emit(Provider.turnInterrupted(t)),
      Story.when(returnsUnreadAnswer(t)),
      Story.when(Thread.send(t, "second check", daily)),
      Story.turnStarts(t, /second check/),
      Story.when(Thread.resumeQueue(t)),
      Story.emit(Provider.turnRunning(t, 100)),
      Story.emit(Provider.turnCompleted(t)),
      Story.turnStarts(t, /Delete these\?\nYes$/),
      Story.projection(t, (p) => {
        const asking = ordered(p)[1]?.providerThreadId;
        const answer = p.messages.find((message) => message.id === "async-answer:ask");
        assert.equal(p.runs.find((run) => run.id === answer?.runId)?.providerThreadId, asking);
      }),
    );
  });
});
