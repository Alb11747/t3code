import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { CodexSettings } from "@t3tools/contracts/settings";
import { CommandId, MessageId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerConfig from "../config.ts";
import * as PortScanner from "../preview/PortScanner.ts";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CodexAdapter from "./Adapters/CodexAdapter.ts";
import { CODEX_DEFAULT_INSTANCE_ID } from "./Adapters/CodexAdapterSupport.ts";
import { makeFakeCodexClient } from "./Adapters/CodexFakeClient.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const decodeCodexSettings = Schema.decodeSync(CodexSettings);
const layerAdapterServices = Layer.mergeAll(
  Layer.effect(ServerConfig.ServerConfig, ProviderReplayHarness.makeReplayServerConfig("capacity")),
  Layer.succeed(
    ProviderEventLoggers.ProviderEventLoggers,
    ProviderEventLoggers.NoOpProviderEventLoggers,
  ),
  ServerSettings.layerTest(),
  IdAllocator.layer,
  PortScanner.layerTest,
  ProviderInstallationGate.layer,
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)), Layer.orDie);

const notice = (threadId: string, turnId: string) => ({
  threadId,
  turnId,
  willRetry: true,
  message: "Reconnecting... 1/5",
  additionalDetails: "Selected model is at capacity. Please try a different model.",
  codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
});
const threadId = ThreadId.make("thread:capacity");
it.effect.each([
  "steer",
  "late",
  "stop-wait",
  "timeout-wait",
  "stuck-next",
  "no-notice",
  "quiet",
  "stuck",
  "child",
  "stop-silent",
  "stop-backoff",
  "stop-next",
  "stop-child",
] as const)("Codex capacity with the session manager (%s)", (mode) =>
  Effect.gen(function* () {
    const starts: string[] = [];
    const busy = mode === "quiet" || mode === "stuck" || mode === "stop-child";
    const fake = yield* makeFakeCodexClient({
      onTurnInterrupt: ({ threadId, turnId, controller }) =>
        Effect.gen(function* () {
          if (mode.endsWith("-wait")) yield* Effect.sleep("3 minutes");
          if (mode === "late") {
            yield* Effect.sleep("30 seconds");
            yield* controller.emitItem({
              threadId,
              turnId,
              phase: "started",
              item: {
                type: "userMessage",
                id: "late",
                clientId: "Stay here",
                content: [{ type: "text", text: "Stay here", text_elements: [] }],
              },
            });
          }
          yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
        }),
      onTurnStart: ({ threadId, turnId, prompt, params, controller }) =>
        Effect.gen(function* () {
          starts.push(prompt);
          if (starts.length > 1 && mode !== "stuck-next") {
            if (mode === "no-notice" && starts.length === 2) return;
            if (mode === "stop-next") return;
            if (mode === "steer" || mode === "late")
              yield* controller.emitItem({
                threadId,
                turnId,
                phase: "completed",
                item: {
                  type: "userMessage",
                  id: "receipt",
                  clientId: Reflect.get(params as object, "clientUserMessageId"),
                  content: [{ type: "text", text: prompt, text_elements: [] }],
                },
              });
            return yield* controller.emitTextTurn({ threadId, turnId, text: "Done" });
          }
          if (busy || mode === "child" || (mode === "stuck-next" && starts.length === 2)) {
            yield* controller.emitSubagentStarted({
              parentThreadId: threadId,
              parentTurnId: turnId,
              childThreadId: "child",
              childTurnId: "work",
            });
            if (mode === "child") {
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              return yield* controller.emitError(notice("child", "work"));
            }
          }
          yield* controller.emitError(notice(threadId, turnId));
        }),
    });
    const registry = ProviderAdapterRegistry.layerFromAdaptersEffect(
      CodexAdapter.createCodexAdapter({
        instanceId: CODEX_DEFAULT_INSTANCE_ID,
        displayName: undefined,
        enabled: true,
        config: decodeCodexSettings({}),
        environment: [],
      }).pipe(Effect.map((adapter) => [adapter])),
    ).pipe(Layer.provide(fake.factoryLayer), Layer.provide(layerAdapterServices));
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create"),
        threadId,
        projectId: ProjectId.make("project:capacity"),
        title: "Capacity",
        modelSelection: { instanceId: CODEX_DEFAULT_INSTANCE_ID, model: "gpt-astra" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const retry = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "error" &&
            event.payload.retry != null,
        ),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      const terminal = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            ["completed", "failed", "interrupted"].includes(event.payload.status),
        ),
        Stream.runHead,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("start"),
        threadId,
        messageId: MessageId.make("message:first"),
        text: "Do the work.",
        attachments: [],
        createdBy: "user",
        creationSource: "web",
        dispatchMode: { type: "start_immediately" },
      });
      const drain = worker.drain();
      yield* drain;

      yield* Fiber.join(retry);
      const projection = () => orchestrator.getThreadProjection(threadId);
      const advance = Effect.fnUntraced(function* (
        duration: `${number} ${"minutes" | "minute" | "second"}`,
      ) {
        yield* TestClock.adjust(duration);
        yield* drain;
      });
      yield* advance("5 minutes");
      const runId = (yield* projection()).runs[0]!.id;
      if (mode === "steer" || mode === "late" || mode.endsWith("-wait")) {
        for (const text of ["Stay here", "Skip B"]) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(text),
            threadId,
            messageId: MessageId.make(text),
            text,
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "steer_active", targetRunId: runId },
          });
          yield* drain;
        }
      }
      if (mode !== "stop-silent") yield* advance("9 minutes");
      if (mode !== "stop-silent" && mode !== "stop-backoff") yield* advance("2 minutes");
      if (mode === "timeout-wait") {
        yield* advance("2 minutes");
        assert.equal((yield* projection()).runs[0]?.status, "failed");
        assert.lengthOf(starts, 1);
        return;
      }
      if (mode.startsWith("stop")) {
        const count = starts.length;
        assert.equal(count, mode === "stop-next" ? 2 : 1);
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop"),
          threadId,
          runId,
        });
        yield* drain;
        yield* advance("1 second");
        assert.equal((yield* projection()).runs[0]?.status, "interrupted");
        yield* Fiber.join(terminal);
        yield* advance("35 minutes");
        assert.lengthOf(starts, count);
        return;
      }
      if (busy || mode === "stuck-next") {
        assert.equal((yield* projection()).runs[0]?.status, "running");
        if (mode === "stuck" || mode === "stuck-next") {
          if (mode === "stuck-next") {
            assert.lengthOf(starts, 2);
            yield* advance("15 minutes");
          }
          yield* advance("20 minutes");
          yield* Fiber.join(terminal);
          const result = yield* projection();
          assert.equal(result.runs[0]?.status, "failed");
          assert.match(
            result.turnItems.findLast((i) => i.type === "error")!.failure.message,
            /capacity/i,
          );
          return;
        }
        yield* fake.controller.completeTurn({
          threadId: "child",
          turnId: "work",
          status: "completed",
        });
        yield* advance("1 minute");
      }
      if (mode === "no-notice") yield* advance("16 minutes");
      if (mode === "child") {
        assert.equal((yield* projection()).subagents.at(-1)?.status, "failed");
        yield* advance("1 minute");
      }
      if (mode === "steer" || mode === "late") {
        assert.deepEqual(
          starts[1]?.match(/Stay here|Skip B/g),
          mode === "late" ? ["Skip B"] : ["Stay here", "Skip B"],
        );
        assert.notInclude(starts[1]!, "Do the work.");
      }
      assert.lengthOf(starts, mode === "no-notice" ? 3 : 2);
      yield* Fiber.join(terminal);
      const final = yield* projection();
      assert.equal(final.runs.at(-1)?.status, "completed");
      if (mode === "steer" || mode === "late") {
        assert.lengthOf(final.runs, 1);
        assert.deepEqual(
          final.messages.filter((m) => m.role === "user").map((m) => m.text),
          ["Do the work.", "Stay here", "Skip B"],
        );
      }
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry({ name: mode }, registry, {
          runEffectWorker: false,
        }),
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
