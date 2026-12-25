import { assert, describe, it } from "@effect/vitest";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ScheduledTaskId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";

import { accountMoveCompactionMessageId } from "../src/provider/ThreadAccountRouting.fork.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";
import { projectionOf } from "../testkit/story/ThreadCommands.ts";

const codexModel = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const claudeModel = { instanceId: ProviderInstanceId.make("claude"), model: "claude-sonnet-4-6" };
const altModel = { instanceId: ProviderInstanceId.make("codex_alt"), model: "gpt-5.4" };
const t = Thread.ref("limited");

type Dispatch = Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>;

/** Queues a message with command fields the story builders do not offer. */
const queueWith = (text: string, fields: Partial<Dispatch>) => {
  const queue = Thread.queue(t, text);
  if (queue.peerId !== undefined) return queue;
  return {
    ...queue,
    build: (...args: Parameters<typeof queue.build>) =>
      Effect.map(queue.build(...args), (command) => ({ ...command, ...fields }) as Dispatch),
  };
};

/** What the usage-limit banner's "Continue on <model>" sends. */
const continueOn = (modelSelection: ModelSelection) => {
  const send = Thread.send(t, "Continue where you left off.", { modelSelection });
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
const usageLimit = (promptDropped: boolean, resetInMs = 60 * 60_000) => {
  const failure = Provider.turnFailed(t, {
    message: "Usage limit reached",
    class: "usage_limit",
    code: "usage_limit",
    ...(resetInMs > 0 ? { resetInMs } : {}),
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
  const storyOn = (name: string, defaultModel: ModelSelection) =>
    Story.make({
      name,
      defaultModel,
      providers: {
        codex: { driver: "codex" },
        claude: { driver: "claudeAgent" },
        codex_alt: { driver: "codex" },
      },
    });
  const story = storyOn("limit-continuation", codexModel);
  const claudeStory = storyOn("limit-continuation-from-claude", claudeModel);
  const { codex, claude, codex_alt } = story.providers;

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

      Story.when(continueOn(claudeModel)),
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

  it.effect.each([
    { reset: "a known", resetInMs: 60 * 60_000 },
    { reset: "an unknown", resetInMs: 0 },
  ])("takes the limited provider's queue along with $reset reset", ({ resetInMs }) => {
    const moveCompaction = accountMoveCompactionMessageId(t, 1);
    return claudeStory(
      Story.runningTurn(t, "Look at the build"),
      Story.when(
        queueWith("/compact", {
          messageId: moveCompaction,
          modelSelection: claudeModel,
          createdBy: "agent",
          creationSource: "server",
        }),
        queueWith("After the compaction", {
          modelSelection: claudeModel,
          afterCompactionMessageId: moveCompaction,
        }),
        Thread.queue(t, "Follow-up", { modelSelection: claudeModel }),
        // Claude's adapter holds what this notice would show; no other provider has it.
        Thread.queue(t, "Background task finished", {
          createdBy: "agent",
          creationSource: "provider",
          notification: {
            source: { kind: "background_task" },
            outcome: "updated",
            summary: "Background activity updated",
          },
        }),
        Thread.queue(t, "Second opinion", { modelSelection: altModel }),
      ),
      Story.emit(usageLimit(false, resetInMs)),

      Story.when(continueOn(codexModel)),
      Story.call(claude.unloadThread, { threadId: t }),
      Story.succeed(claude.unloadThread),
      Story.turnStarts(t, /Look at the build/, { provider: codex }),
      Story.when(Thread.queue(t, "Agent update", { createdBy: "agent", creationSource: "mcp" })),
      Story.emit(Provider.turnCompleted(t)),

      Story.turnStarts(t, /After the compaction/, { provider: codex, model: codexModel.model }),
      Story.emit(Provider.turnCompleted(t)),
      Story.turnStarts(t, /Follow-up/, { provider: codex, model: codexModel.model }),
      Story.emit(Provider.turnCompleted(t)),
      Story.call(codex.unloadThread, { threadId: t }),
      Story.succeed(codex.unloadThread),
      Story.turnStarts(t, /Second opinion/, { provider: codex_alt }),
      Story.emit(Provider.turnCompleted(t)),
      Story.turnStarts(t, /Agent update/, { provider: codex_alt }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, ({ runs, messages }) => {
        const cancelled = runs.filter(({ status }) => status === "cancelled");
        assert.deepEqual(
          cancelled.map((run) => messages.find(({ id }) => id === run.userMessageId)?.text),
          ["/compact", "Background task finished"],
        );
      }),
    );
  });

  it.effect("starts messages whose compaction finished on the limited provider", () =>
    story(
      Story.runningTurn(t, "Look at the build"),
      // The later messages join the first one's compaction.
      Story.when(
        queueWith("Fix the lint step", { modelSelection: codexModel, compactFirst: true }),
        queueWith("Then the types", { modelSelection: codexModel, compactFirst: true }),
        queueWith("Second opinion", { modelSelection: altModel, compactFirst: true }),
      ),
      Story.emit(Provider.turnCompleted(t)),
      Story.call(codex.compactThread, { threadId: t }),
      Story.succeed(codex.compactThread),
      Story.emit(Provider.turnRunning(t)),
      Story.emit(
        Provider.turnItem(t, {
          id: "compaction-codex",
          type: "compaction",
          driver: ProviderDriverKind.make("codex"),
          status: "completed",
        }),
      ),
      Story.emit(Provider.turnCompleted(t)),
      Story.turnStarts(t, /Fix the lint step/, { provider: codex }),
      Story.emit(usageLimit(false)),

      Story.when(continueOn(claudeModel)),
      Story.call(codex.unloadThread, { threadId: t }),
      Story.succeed(codex.unloadThread),
      Story.turnStarts(t, /Continue where you left off/, { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.turnStarts(t, /Then the types/, { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.call(claude.unloadThread, { threadId: t }),
      Story.succeed(claude.unloadThread),
      Story.turnStarts(t, /Second opinion/, { provider: codex_alt }),
      Story.emit(Provider.turnCompleted(t)),
    ),
  );
});
