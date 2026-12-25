import { assert, describe, it } from "@effect/vitest";
import { ClaudeSettings } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

import * as ClaudeAdapterV2 from "./ClaudeAdapter.ts";
import { claudeRunnerError, makeFakeClaudeQueryRunner } from "./ClaudeQueryFake.ts";

// Fork (rules: restart-delivery): ClaudeFailurePolicy.fork.ts retries a mid-turn transport crash in
// the same run, so the shared contract's "transport dies mid-turn" case is replaced for Claude by
// these variants. Each answers the one resumed query, so the stream must reach a terminal.

const DEFAULT_CLAUDE_SETTINGS = Schema.decodeSync(ClaudeSettings)({});
const RETRY_PROMPT = "Continue from where you stopped.";
// claudeOverloadRetryDelayMs caps the first attempt's backoff at 10 s.
const FIRST_RETRY_MAX_DELAY = "10 seconds";

const offerText = (message: { readonly message: { readonly content: unknown } }) =>
  typeof message.message.content === "string" ? message.message.content : "";

const runTransportCrash = (resumed: "answers" | "fails") =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const cwd = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-contract-crash-fork-" });
    const attachmentsDir = yield* fileSystem.makeTempDirectoryScoped({
      prefix: "t3-claude-contract-att-",
    });
    const started = yield* Deferred.make<void>();
    const fake = yield* makeFakeClaudeQueryRunner({
      onOffer: (_message, controller, processIndex) => {
        if (processIndex === 0) return Deferred.succeed(started, undefined).pipe(Effect.asVoid);
        if (resumed === "answers")
          return controller
            .emitAssistantText("Recovered reply", undefined, processIndex)
            .pipe(
              Effect.andThen(controller.emitResult({ result: "Recovered reply" }, processIndex)),
            );
        // A permanent error code is never retried, so the resumed query fails the turn.
        return controller.failProcess(
          processIndex,
          new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
            method: "stream",
            cause: Object.assign(new Error("Claude authentication failed"), {
              errorClass: "authentication_failed",
            }),
          }),
        );
      },
    });
    const adapter = yield* ClaudeAdapterV2.makeClaudeAdapter({
      instanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
      settings: DEFAULT_CLAUDE_SETTINGS,
      environment: {},
      attachmentsDir,
      fileSystem,
      path: yield* Path.Path,
      random: yield* SecureRandom.SecureRandom,
      idAllocator: yield* IdAllocator.IdAllocatorV2,
      queryRunner: fake.runner,
    });
    const harness = yield* AdapterHarness.open(adapter, { cwd, model: "claude-sonnet-4-6" });
    const thread = yield* harness.ensureThread();
    const turn = yield* thread.startTurn("Crash mid-turn");
    yield* Deferred.await(started);
    yield* fake.controller.failStream(claudeRunnerError("stream", "Claude CLI crashed"));

    yield* harness.awaitEventOf(
      "turn_item.updated",
      (event) =>
        event.turnItem.type === "error" &&
        event.turnItem.status === "running" &&
        (event.turnItem.retry?.retryDelayMs ?? null) !== null,
      "scheduled provider retry",
    );
    yield* TestClock.adjust(FIRST_RETRY_MAX_DELAY);

    const outcome = yield* Effect.raceFirst(
      turn
        .awaitTerminal()
        .pipe(Effect.map((terminal) => ({ kind: "terminal" as const, terminal }))),
      harness.awaitStreamExit().pipe(Effect.map((exit) => ({ kind: "stream" as const, exit }))),
    );
    assert.equal(
      outcome.kind,
      "terminal",
      `stream ended without a terminal\n${harness.formatEventLog()}`,
    );

    assert.equal(fake.controller.processCount(), 2, "expected exactly one resumed query");
    const offers = fake.controller.offers();
    assert.equal(offers.length, 2, "expected the prompt and one retry offer");
    assert.equal(offerText(offers[1]!), RETRY_PROMPT);
    return { harness, turn, terminal: outcome.kind === "terminal" ? outcome.terminal : undefined };
  });

describe("ClaudeAdapterV2 transport crash mid-turn (fork contract variant)", () => {
  it.effect("settles the turn after one retry when the resumed query answers", () =>
    runTransportCrash("answers").pipe(
      Effect.tap(({ harness, terminal }) =>
        Effect.sync(() => {
          assert.equal(terminal?.status, "completed", harness.formatEventLog());
          assert.isNull(terminal?.failure ?? null);
          assert.include(harness.assistantText(), "Recovered reply");
        }),
      ),
      Effect.scoped,
      Effect.provide(AdapterHarness.testLayer()),
    ),
  );

  it.effect("fails the turn without hanging when the one retry fails permanently", () =>
    runTransportCrash("fails").pipe(
      Effect.tap(({ harness, terminal }) =>
        Effect.sync(() => {
          assert.equal(terminal?.status, "failed", harness.formatEventLog());
          assert.isNotNull(terminal?.failure ?? null);
          assert.equal(terminal?.failure?.code, "authentication_failed");
          assert.isUndefined(
            harness.terminals().find((entry) => entry.status === "completed"),
            "transport crash must not record a completed terminal",
          );
        }),
      ),
      Effect.scoped,
      Effect.provide(AdapterHarness.testLayer()),
    ),
  );
});
