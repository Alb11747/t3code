import { assert, describe, it } from "@effect/vitest";
import type * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerSettings from "../../serverSettings.ts";

import type { OpenCodexHarness } from "./CodexAdapterV2.test.ts";
import { CODEX_COMPACTION_LOOP_CODE } from "./CodexCompactionLoop.fork.ts";
import type { FakeCodexClientController } from "./CodexFakeClient.ts";

const WINDOW = 258_400;
const usage = (inputTokens: number, totalTokens = inputTokens) => ({
  totalTokens,
  inputTokens,
  cachedInputTokens: 0,
  outputTokens: 0,
  reasoningOutputTokens: 0,
});

/** The incident trace: each compaction's estimate, then a first real request still near the window. */
const emitLoop = (
  controller: FakeCodexClientController,
  threadId: string,
  turnId: string,
  options: { readonly whileCommandRuns?: string } = {},
) =>
  Effect.gen(function* () {
    const tokens = (last: ReturnType<typeof usage>) =>
      controller.emitNotification("thread/tokenUsage/updated", {
        threadId,
        turnId,
        tokenUsage: { total: last, last, modelContextWindow: WINDOW },
      });
    const compaction = (id: string, atMs: number) =>
      Effect.gen(function* () {
        const item = { type: "contextCompaction", id };
        yield* controller.emitItem({ phase: "started", threadId, turnId, item, atMs });
        yield* tokens(usage(0, 85_947));
        yield* controller.emitItem({ phase: "completed", threadId, turnId, item, atMs: atMs + 1 });
      });
    yield* compaction("compact-1", 1_782_622_500_000);
    yield* tokens(usage(239_326));
    yield* compaction("compact-2", 1_782_622_570_000);
    if (options.whileCommandRuns !== undefined) {
      yield* controller.emitCommand({
        phase: "started",
        threadId,
        turnId,
        id: options.whileCommandRuns,
        command: "make test",
        status: "inProgress",
      });
    }
    yield* tokens(usage(239_574));
  });

/** rules.md#compaction-loop: the Codex side of a compaction-loop stop and its recovery check. */
export function runCodexCompactionLoopForkSuite(
  openCodexHarness: OpenCodexHarness,
  layerAdapterTest: ReturnType<typeof AdapterHarness.testLayer>,
) {
  describe("CodexAdapterV2 compaction loop", () => {
    it.effect("stops a looping turn only after its running command ends", () =>
      Effect.gen(function* () {
        const looped = yield* Deferred.make<void>();
        const finishCommand = yield* Deferred.make<void>();
        const { thread, controller } = yield* openCodexHarness({
          scenario: "compaction-loop-stop",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* emitLoop(controller, threadId, turnId, { whileCommandRuns: "cmd-1" });
                yield* Deferred.succeed(looped, undefined);
                yield* Deferred.await(finishCommand);
                yield* controller.emitCommand({
                  phase: "completed",
                  threadId,
                  turnId,
                  id: "cmd-1",
                  command: "make test",
                  status: "completed",
                  exitCode: 0,
                });
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "interrupted" }),
          },
        });
        const turn = yield* thread.startTurn("Keep going.");
        yield* Deferred.await(looped);
        for (let i = 0; i < 20; i++) yield* Effect.yieldNow;
        const interrupts = () => controller.requests().filter((r) => r.method === "turn/interrupt");
        assert.isEmpty(interrupts(), "a running command is never interrupted");
        yield* Deferred.succeed(finishCommand, undefined);
        const terminal = yield* turn.awaitTerminal();
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.code, CODEX_COMPACTION_LOOP_CODE);
        assert.equal(terminal.failure.class, "provider_error");
        assert.match(terminal.failure.message, /239326 and 239574 of 258400/);
        assert.lengthOf(interrupts(), 1);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect("fails a looping turn that completes on its own before the stop", () =>
      Effect.gen(function* () {
        const { thread, controller } = yield* openCodexHarness({
          scenario: "compaction-loop-natural-end",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* emitLoop(controller, threadId, turnId, { whileCommandRuns: "cmd-1" });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const terminal = yield* (yield* thread.startTurn("Keep going.")).awaitTerminal();
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.code, CODEX_COMPACTION_LOOP_CODE);
        assert.isEmpty(controller.requests().filter((r) => r.method === "turn/interrupt"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect.each([
      { name: "measures a reloaded thread", sampleInput: 116_000, ok: true },
      { name: "keeps a still-oversized thread held", sampleInput: 239_000, ok: false },
      {
        name: "refuses to spend once Codex is paused during the recheck",
        sampleInput: 116_000,
        ok: false,
        pauseDuringRecheck: true,
      },
    ])("$name with one sample and no turn", ({ sampleInput, ok, pauseDuringRecheck }) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const settings = yield* ServerSettings.ServerSettingsService;
        const codexHome = yield* fileSystem.makeTempDirectoryScoped();
        yield* fileSystem.writeFileString(
          `${codexHome}/models_cache.json`,
          // oxlint-disable-next-line effecttsgo/global-json-in-effect -- fixed test data
          JSON.stringify({
            client_version: "0.200.0",
            models: [
              {
                slug: "gpt-5.4",
                context_window: 272_000,
                effective_context_window_percent: 95,
                tool_mode: "code_mode_only",
                supports_search_tool: true,
                use_responses_lite: true,
              },
            ],
          }),
        );
        let stoppedTurnId = "";
        const { thread, controller, harness, nativeThreadId } = yield* openCodexHarness({
          scenario: `compaction-loop-check-${ok}`,
          client: {
            codexHome,
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.sync(() => (stoppedTurnId = turnId)).pipe(
                Effect.andThen(emitLoop(controller, threadId, turnId)),
              ),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "interrupted" }),
            onRequest: (method, params, controller, fallback) => {
              switch (method) {
                case "thread/turns/list":
                  return Effect.succeed({
                    data: [
                      {
                        id: stoppedTurnId,
                        items: [],
                        itemsView: "notLoaded",
                        status: "interrupted",
                        error: null,
                        startedAt: 1_782_622_440,
                        completedAt: 1_782_622_600,
                        durationMs: 160_000,
                      },
                    ],
                    nextCursor: null,
                  });
                case "thread/goal/get":
                  return Effect.succeed({ goal: null });
                case "thread/unsubscribe":
                  return controller
                    .schedule(controller.emitNotification("thread/closed", params))
                    .pipe(Effect.as({ status: "unsubscribed" }));
                case "thread/sample":
                  return Effect.succeed({
                    sourceTurnId: stoppedTurnId,
                    responseId: "sample-response",
                    text: "OK",
                    inputTokens: sampleInput,
                    cachedInputTokens: 0,
                    outputTokens: 2,
                  });
                default:
                  return fallback();
              }
            },
          },
        });
        const terminal = yield* (yield* thread.startTurn("Keep going.")).awaitTerminal();
        assert.equal(terminal.status, "failed");
        const check = yield* harness.session.checkCompactionLoopRecovery!({
          providerThread: thread.currentProviderThread(),
          modelSelection: {
            instanceId: thread.currentProviderThread().providerInstanceId,
            model: "gpt-5.4",
          },
          runtimePolicy: {
            runtimeMode: "full-access",
            interactionMode: "default",
            cwd: "/workspace",
          },
          expectedNativeTurnId: stoppedTurnId,
          recordedWindow: WINDOW,
          ...(pauseDuringRecheck === true
            ? {
                beforeSample: settings
                  .updateSettings({ codexPaused: true })
                  .pipe(Effect.orDie, Effect.as(undefined)),
              }
            : {}),
        });
        assert.equal(check.ok, ok, check.ok ? check.detail : check.reason);
        if (pauseDuringRecheck === true) {
          assert.isFalse(controller.requests().some((r) => r.method === "thread/sample"));
          return;
        }
        const methods = controller
          .requests()
          .map((request) => request.method)
          .filter((method) =>
            [
              "turn/start",
              "turn/interrupt",
              "thread/turns/list",
              "thread/goal/get",
              "thread/unsubscribe",
              "thread/resume",
              "thread/sample",
            ].includes(method),
          );
        assert.deepEqual(methods.slice(methods.indexOf("thread/turns/list")), [
          "thread/turns/list",
          "thread/goal/get",
          "thread/unsubscribe",
          "thread/resume",
          "thread/sample",
        ]);
        assert.lengthOf(
          controller.requests().filter((request) => request.method === "turn/start"),
          1,
          "the check never starts a turn",
        );
        const sample = controller.requests().find((request) => request.method === "thread/sample");
        assert.deepInclude(sample?.params as object, {
          threadId: nativeThreadId(),
          expectedTurnId: stoppedTurnId,
        });
      }).pipe(
        Effect.scoped,
        Effect.provide(Layer.mergeAll(layerAdapterTest, ServerSettings.layerTest())),
      ),
    );
  });
}
