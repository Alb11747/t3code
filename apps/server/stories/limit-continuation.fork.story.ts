import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId, ScheduledTaskId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { Provider, Story, Thread } from "../testkit/story/Story.ts";
import { projectionOf } from "../testkit/story/ThreadCommands.ts";

const codexModel = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const claudeModel = { instanceId: ProviderInstanceId.make("claude"), model: "claude-sonnet-4-6" };
const t = Thread.ref("limited");

/** What the usage-limit banner's "Continue on <model>" sends. */
const continueOnClaude = () => {
  const send = Thread.send(t, "Continue where you left off.", { modelSelection: claudeModel });
  if (send.peerId !== undefined) return send;
  return {
    ...send,
    build: Effect.fnUntraced(function* (...[ctx, threadId]: Parameters<typeof send.build>) {
      const { runs } = yield* projectionOf(ctx.orchestrator, threadId);
      const limited = runs.findLast((run) => run.status === "failed")!;
      return { ...(yield* send.build(ctx, threadId)), manualContinuationOfRunId: limited.id };
    }),
  };
};

/** A usage limit that ends the turn; `promptDropped` when the provider never took its prompt. */
const usageLimit = (promptDropped: boolean) => {
  const failure = Provider.turnFailed(t, {
    message: "Usage limit reached",
    class: "usage_limit",
    code: "usage_limit",
    resetInMs: 60 * 60_000,
  });
  return {
    ...failure,
    build: (...args: Parameters<typeof failure.build>) =>
      Effect.map(failure.build(...args), (built) => ({
        ...built,
        events: built.events.map((event) =>
          promptDropped && event.type === "turn.terminal"
            ? { ...event, promptDropped: true as const }
            : event,
        ),
      })),
  };
};

// rules.md#limit-continuation
describe("Spec: Continue a limited thread on another provider", () => {
  const story = Story.make({
    name: "limit-continuation",
    defaultModel: codexModel,
    providers: { codex: { driver: "codex" }, claude: { driver: "claudeAgent" } },
  });
  const { codex, claude } = story.providers;

  it.effect.each([
    { when: "after", request: "Continue where you left off\\." },
    { when: "before", request: "Fix the lint step" },
  ])("hands over a turn limited $when Codex took its message", ({ when, request }) =>
    story(
      Story.runningTurn(t, "Look at the build"),
      Story.emit(Provider.assistantMessage(t, "The lint step fails")),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "Fix the lint step")),
      Story.turnStarts(t, "Fix the lint step", { provider: codex }),
      Story.emit(usageLimit(when === "before")),

      Story.when(continueOnClaude()),
      Story.call(codex.unloadThread, { threadId: t }),
      Story.succeed(codex.unloadThread),
      Story.turnStarts(
        t,
        new RegExp(`The lint step fails[^]*Fix the lint step[^]*User message:\\n${request}$`),
        { provider: claude },
      ),
      Story.projection(t, ({ thread, messages }) => {
        assert.deepEqual(thread.modelSelection, claudeModel);
        // The chat shows the stopped message once; the continuation adds no text of its own.
        assert.deepEqual(
          messages.filter(({ role }) => role === "user").map(({ text }) => text),
          ["Look at the build", "Fix the lint step", ""],
        );
      }),
      Story.emit(Provider.turnCompleted(t)),

      // Neither names a model, so both follow the thread.
      ...(when === "after"
        ? [
            Story.when(
              Thread.send(t, "Agent update", { createdBy: "agent", creationSource: "mcp" }),
            ),
            ...Story.turnStarts(t, /Agent update/, { provider: claude }),
            Story.emit(Provider.turnCompleted(t)),
            Story.when(
              Thread.send(t, "Hourly check", {
                scheduledTaskId: ScheduledTaskId.make("task:hourly"),
              }),
            ),
            ...Story.turnStarts(t, /Hourly check/, { provider: claude }),
            Story.emit(Provider.turnCompleted(t)),
            Story.runs(t, ["completed", "failed", "completed", "completed", "completed"]),
          ]
        : [Story.runs(t, ["completed", "failed", "completed"])]),
    ),
  );
});
