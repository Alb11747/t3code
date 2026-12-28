import { assert, it } from "@effect/vitest";
import {
  RunId,
  RunAttemptId,
  ProviderTurnId,
  ProviderThreadId,
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import { RouterStallPinError } from "../provider/ThreadAccountRouting.fork.ts";
import * as EventSink from "./EventSink.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as Orchestrator from "./Orchestrator.ts";
import { driver, nextTurnSelectionHarness } from "./SteeringCompletion.integration.fork.testkit.ts";

const start = Effect.fn("startReportingTurn")(function* (threadId: ThreadId) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("dispatch"),
    messageId: MessageId.make("first"),
    threadId,
    text: "Continue",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "user",
    creationSource: "web",
  });
  yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
});

it.effect.each(["bound", "cleared", "fork"] as const)("passes reporting context for %s", (state) =>
  Effect.gen(function* () {
    const { layer, createThread, started } = yield* nextTurnSelectionHarness(
      "report-context-" + state,
    );
    yield* Effect.gen(function* () {
      const threadId = yield* createThread;
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const { thread } = yield* orchestrator.getThreadProjection(threadId);
      const updatedAt = "2026-11-23T14:02:17.000Z";
      yield* sink.write({
        events: [
          {
            id: EventId.make("report"),
            threadId,
            type: "thread.metadata-updated",
            occurredAt: yield* DateTime.now,
            payload: {
              ...thread,
              reportTo:
                state === "bound"
                  ? {
                      threadId: ThreadId.make("report-owner"),
                      environmentId: EnvironmentId.make("linked-env"),
                      boundAt: updatedAt,
                    }
                  : null,
              ...(state === "cleared" ? { reportToClearedAt: updatedAt } : {}),
            },
          },
        ],
      });
      yield* start(threadId);
      yield* sink.stream({ threadId, eventType: "provider-turn.updated" }).pipe(Stream.runHead);
      assert.lengthOf(started, 1);
      assert.deepEqual(
        started[0]!.appContext ?? [],
        state === "fork"
          ? []
          : [
              {
                key: "t3_report_to",
                text:
                  state === "bound"
                    ? "This thread reports to <t3-thread://v2/linked-env/report-owner>."
                    : "This thread no longer has a reporting thread.",
                updatedAt,
              },
            ],
      );
    }).pipe(Effect.provide(layer));
  }),
);

it.effect.each([
  "ClaudeSettingsLaunchArgError",
  "ClaudeMcpRegistrationTimeoutError",
  "rejected prompt",
])("keeps %s visible instead of parking the Claude run", (failure) =>
  Effect.gen(function* () {
    const providerDriver = ProviderDriverKind.make("claudeAgent");
    const { layer, createThread } = yield* nextTurnSelectionHarness("claude-refusal", {
      providerDriver,
      beforePrompt: ({ threadId, providerThread, runId }) =>
        failure === "rejected prompt"
          ? Effect.void
          : Effect.fail(
              new ProviderAdapter.ProviderAdapterTurnStartError({
                driver: providerDriver,
                threadId,
                providerThreadId: providerThread.id,
                runId,
                cause: { _tag: failure },
                refusedBeforePrompt: true,
              }),
            ),
      rejectPrompt: () => failure === "rejected prompt",
      rejectionConfirmed: false,
    });
    yield* Effect.gen(function* () {
      const threadId = yield* createThread;
      yield* start(threadId);
      const projection = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
      assert.equal(projection.runs[0]?.status, "failed");
      assert.isTrue(projection.turnItems.some((item) => item.type === "error"));
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("records a wrapped stall pin failure in the terminal error", () =>
  Effect.gen(function* () {
    const { layer, createThread } = yield* nextTurnSelectionHarness("stall-pin", {
      beforePrompt: ({ threadId, providerThread, runId }) =>
        Effect.fail(
          new ProviderAdapter.ProviderAdapterTurnStartError({
            driver,
            threadId,
            providerThreadId: providerThread.id,
            runId,
            cause: new RouterStallPinError({ threadId }),
            refusedBeforePrompt: true,
          }),
        ),
    });
    yield* Effect.gen(function* () {
      const threadId = yield* createThread;
      yield* start(threadId);
      const sink = yield* EventSink.EventSinkV2;
      yield* sink.stream({ threadId, eventType: "run.updated" }).pipe(
        Stream.filter(
          ({ event }) => event.type === "run.updated" && event.payload.status === "failed",
        ),
        Stream.runHead,
      );
      const projection = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
      const error = projection.turnItems.find((item) => item.type === "error");
      assert.equal(error?.failure.code, "RouterStallPinError");
      assert.include(error?.failure.message ?? "", "could not confirm the waiting account pin");
    }).pipe(Effect.provide(layer));
  }),
);

it("routes boundary reservations and receipts only to the owning root turn", () => {
  const identity = (id: string) => ({
    threadId: ThreadId.make(id),
    runId: RunId.make(id),
    attemptId: RunAttemptId.make(id),
    providerThreadId: ProviderThreadId.make(id),
  });
  const first = identity("first");
  const second = identity("second");
  const firstTurnId = ProviderTurnId.make("first");
  const firstAfterTurn = RunExecutionService.makeProviderEventRoutingState({
    identity: first,
    providerTurnId: firstTurnId,
  });
  const secondAfterTurn = RunExecutionService.makeProviderEventRoutingState({
    identity: second,
    providerTurnId: firstTurnId,
  });
  for (const step of ["reserve", "receipt"] as const) {
    const boundary: ProviderAdapter.ProviderAdapterEvent = {
      type: "boundary_messages.updated",
      driver,
      threadId: first.threadId,
      runId: first.runId,
      providerTurnId: firstTurnId,
      step,
      offers: [],
    };
    assert.isTrue(RunExecutionService.routeProviderEvent(boundary, first, firstAfterTurn)[0]);
    assert.isFalse(RunExecutionService.routeProviderEvent(boundary, second, secondAfterTurn)[0]);
    assert.isFalse(
      RunExecutionService.routeProviderEvent(
        { ...boundary, providerTurnId: ProviderTurnId.make("provider-turn:replacement") },
        first,
        firstAfterTurn,
      )[0],
    );
  }
});
