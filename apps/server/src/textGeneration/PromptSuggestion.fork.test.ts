import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  ProjectId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import {
  makeMessage,
  makeRun,
  messageUpdatedEvent,
  runEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as PromptSuggestion from "./PromptSuggestion.fork.ts";

const instanceId = ProviderInstanceId.make("codex");

function makeHarness() {
  const prompts: Array<string> = [];
  const model = { reply: "Run the tests" };
  const layer = PromptSuggestion.layer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        ProviderReplayHarness.layerWithRegistry(
          { name: "prompt-suggestion" },
          ProviderAdapterRegistry.layerFromAdapters([
            {
              instanceId,
              driver: ProviderDriverKind.make("codex"),
              getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
              planSelectionTransition: () =>
                Effect.succeed({ type: "apply_on_next_turn" as const }),
              openSession: () => Effect.die("a suggestion must not wake the thread"),
            } as ProviderAdapter.ProviderAdapter["Service"],
          ]),
          {
            databaseLayer: SqlitePersistence.layerMemory,
            runEffectWorker: false,
            textGeneration: {
              generateTranscriptionPostProcessing: ({ prompt }) =>
                Effect.sync(() => {
                  prompts.push(prompt);
                  return { transcription: model.reply };
                }),
            },
          },
        ),
        ServerSettings.layerTest(),
        ProviderRegistry.layerEmpty,
        NodeServices.layer,
      ),
    ),
  );
  return { layer, prompts, model };
}

const createThread = Effect.fnUntraced(function* (id: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const threadId = ThreadId.make(id);
  yield* threads.dispatch({
    type: "thread.create",
    commandId: CommandId.make(`create:${id}`),
    projectId: ProjectId.make("project:prompt-suggestion"),
    threadId,
    title: id,
    modelSelection: { instanceId, model: "test" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  return threadId;
});

/** A finished turn: its prompt, then what the agent said, the last of which is the answer. */
const recordTurn = Effect.fnUntraced(function* (
  threadId: ThreadId,
  ordinal: number,
  prompt: string,
  replies: ReadonlyArray<string>,
  options: {
    readonly run?: Partial<OrchestrationV2Run>;
    readonly prompt?: Partial<OrchestrationV2ConversationMessage>;
  } = {},
) {
  const eventSink = yield* EventSink.EventSinkV2;
  const runId = RunId.make(`${threadId}:run:${ordinal}`);
  const at = (offset: number) => DateTime.makeUnsafe(ordinal * 60_000 + offset);
  const message = (
    index: number,
    text: string,
    overrides: Partial<OrchestrationV2ConversationMessage>,
  ) => {
    const id = `${runId}:${index}`;
    return messageUpdatedEvent(
      id,
      makeMessage(threadId, MessageId.make(id), at(index), { runId, text, ...overrides }),
    );
  };
  yield* eventSink.write({
    events: [
      runEvent(
        `${runId}:created`,
        "run.created",
        makeRun(threadId, runId, at(0), { ordinal, ...options.run }),
      ),
      message(0, prompt, { role: "user", ...options.prompt }),
      ...replies.map((text, index) => message(index + 1, text, { role: "assistant" })),
    ],
  });
  return runId;
});

const historyOf = (prompt: string | undefined) =>
  prompt?.split("<chat>\n")[1]?.split("\n</chat>")[0];

it.effect("reads each recent turn's prompt and final answer, and no older or undone turn", () => {
  const { layer, prompts } = makeHarness();
  return Effect.gen(function* () {
    const { request } = yield* PromptSuggestion.PromptSuggestion;
    const threadId = yield* createThread("thread:long");
    // More commentary than the 20 messages read, so a plain "last messages" read would lose turns.
    const commentary = Array.from({ length: 25 }, (_, index) => `Commentary ${index}`);
    for (let ordinal = 1; ordinal <= 14; ordinal += 1) {
      yield* recordTurn(threadId, ordinal, `Prompt ${ordinal}`, [
        ...commentary,
        `Answer ${ordinal}`,
      ]);
    }
    yield* recordTurn(threadId, 15, "Nightly check", ["Two tests fail."], {
      // A side conversation: the turns before it still count.
      run: { freshContext: true },
      prompt: { scheduledTaskId: ScheduledTaskId.make("task:nightly") },
    });
    yield* recordTurn(threadId, 16, "Undone prompt", ["Undone answer"], {
      run: { status: "rolled_back" },
    });

    expect(yield* request({ threadId })).toEqual({ text: "Run the tests" });
    expect(historyOf(prompts[0])).toBe(
      [
        ...Array.from(
          { length: 9 },
          (_, index) => `USER:\nPrompt ${index + 6}\n\nAGENT:\nAnswer ${index + 6}`,
        ),
        "AUTOMATIC MESSAGE:\nNightly check\n\nAGENT:\nTwo tests fail.",
      ].join("\n\n"),
    );
  }).pipe(Effect.provide(layer));
});

it.effect("reads an imported chat, and nothing before a fresh start", () => {
  const { layer, prompts } = makeHarness();
  return Effect.gen(function* () {
    const { request } = yield* PromptSuggestion.PromptSuggestion;
    const eventSink = yield* EventSink.EventSinkV2;
    const threadId = yield* createThread("thread:imported");
    yield* eventSink.write({
      events: (["user", "assistant"] as const).map((role, index) =>
        messageUpdatedEvent(
          `imported:${role}`,
          makeMessage(threadId, MessageId.make(role), DateTime.makeUnsafe(index), {
            role,
            text: `Imported ${role}`,
            creationSource: "server",
          }),
        ),
      ),
    });
    yield* recordTurn(threadId, 1, "First own prompt", ["First own answer"]);
    yield* request({ threadId });
    expect(historyOf(prompts[0])).toBe(
      "USER:\nImported user\n\nAGENT:\nImported assistant\n\nUSER:\nFirst own prompt\n\nAGENT:\nFirst own answer",
    );
    yield* recordTurn(threadId, 2, "After clear", ["Fresh answer"], {
      run: { freshContext: true },
    });
    yield* request({ threadId });
    expect(historyOf(prompts[1])).toBe("USER:\nAfter clear\n\nAGENT:\nFresh answer");
  }).pipe(Effect.provide(layer));
});

it.effect(
  "reads a new fork's source turn, and asks no model about an empty or unsent thread",
  () => {
    const { layer, prompts, model } = makeHarness();
    return Effect.gen(function* () {
      const { request } = yield* PromptSuggestion.PromptSuggestion;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const source = yield* createThread("thread:source");
      expect(yield* request({ threadId: source })).toEqual({ text: null });
      expect(yield* request({ threadId: ThreadId.make("thread:unsent") })).toEqual({ text: null });
      expect(prompts).toEqual([]);

      const runId = yield* recordTurn(source, 1, "Add a cache", ["Added. Should I test it?"]);
      yield* recordTurn(source, 2, "Later work", ["Done."]);
      const fork = ThreadId.make("thread:fork");
      yield* threads.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("fork"),
        sourceThreadId: source,
        targetThreadId: fork,
        sourcePoint: { type: "run", runId },
        createdBy: "user",
        creationSource: "web",
      });
      model.reply = "NONE";
      expect(yield* request({ threadId: fork })).toEqual({ text: null });
      expect(historyOf(prompts[0])).toBe("USER:\nAdd a cache\n\nAGENT:\nAdded. Should I test it?");
    }).pipe(Effect.provide(layer));
  },
);

it("keeps the newest 24,000 characters", () => {
  const now = DateTime.makeUnsafe(0);
  const history = (...texts: ReadonlyArray<string>) =>
    PromptSuggestion.formatSuggestionHistory(
      texts.map((text, index) =>
        makeMessage(ThreadId.make("thread"), MessageId.make(`${index}`), now, { text }),
      ),
    );
  expect(history("a".repeat(20_000), "b".repeat(5_000))).toBe(`AGENT:\n${"b".repeat(5_000)}`);
  expect(history(`start${"c".repeat(24_000)}`)).toBe(`AGENT:\n${"c".repeat(24_000)}`);
});
