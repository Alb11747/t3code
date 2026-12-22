import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import {
  type OrchestrationV2ThreadProjection,
  ProviderInstanceId,
  ScheduledTaskId,
  type ThreadId,
} from "@t3tools/contracts";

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
