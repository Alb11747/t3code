import type { OrchestratorReceiptRaceFixtures } from "./Orchestrator.receipt-race.test.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as EffectWorker from "./EffectWorker.ts";
import { codexHoldStartEffect, EffectOutboxV2 } from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { presentThreadShell } from "../../../../packages/client-runtime/src/state/models.ts";

export function runOrchestratorReceiptRaceForkSuite({
  modelSelection,
  encodeShellSnapshot,
  decodeLegacyShellSnapshot,
  layerTest,
  providerStarts,
}: OrchestratorReceiptRaceFixtures) {
  it.effect.each([true, false])(
    "claims a held Codex start once when the grant wins the race: %s",
    (grantWins) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = ThreadId.make("thread:credit-race");
        const worktreePath = yield* FileSystem.FileSystem.use((fs) => fs.makeTempDirectoryScoped());

        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create:credit-race"),
          threadId,
          projectId: ProjectId.make("project:receipt-race"),
          title: "Credit grant",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath,
          createdBy: "user",
          creationSource: "web",
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:credit-race"),
          threadId,
          messageId: MessageId.make("message:credit-race"),
          text: "Review the patch.",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
        const now = yield* DateTime.now;
        const token = EventId.make("event:credit-race:held");
        const held = {
          ...run,
          codexUsageHold: { token, reason: "usage-limit", resetAt: null },
        } as const;
        const runEvent = (id: EventId, payload: typeof run) =>
          ({
            id,
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload,
          }) as const;
        const beforeStart = providerStarts();
        yield* sink.write({ events: [runEvent(token, held)] });
        const environment = EnvironmentId.make("environment:credit-race");
        const snapshot = yield* projections.getShellSnapshot();
        const storedShell = snapshot.threads.find((shell) => shell.id === threadId);
        const projectedShell = ProjectionStore.threadShellFromProjection(
          yield* orchestrator.getThreadProjection(threadId),
        );
        assert.isDefined(storedShell);
        assert.equal(presentThreadShell(environment, storedShell).runtime?.status, "waiting");
        assert.equal(presentThreadShell(environment, projectedShell).runtime?.status, "waiting");
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const outbox = yield* EffectOutboxV2;
        yield* outbox.enqueue([
          codexHoldStartEffect({
            threadId,
            runId: run.id,
            attemptId: run.activeAttemptId!,
            token,
            nextCheckAt: DateTime.formatIso(DateTime.add(now, { hours: 1 })),
          }),
        ]);
        while (yield* worker.runOnce()) {
          // Drain the original start and any title effects while the admission is still parked.
        }
        yield* outbox.wakeCodexHolds(threadId);
        const grant = orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("grant:credit-race"),
          threadId,
          allowCodexCreditsForRunId: run.id,
        });
        if (grantWins) {
          const write = sink.writeIfRunCurrent;
          let granted = false;
          using _write = duringRace(sink, "writeIfRunCurrent", (input) => {
            if (
              granted ||
              !input.events.some(
                (event) => event.type === "run.updated" && event.payload.status === "running",
              )
            )
              return write(input);
            granted = true;
            return grant.pipe(Effect.orDie, Effect.andThen(write(input)));
          });
          yield* worker.runOnce();
          assert.isTrue(granted);
          assert.equal(providerStarts() - beforeStart, 0);
          yield* worker.runOnce();
        } else {
          const beforeClaim = yield* projections.getRun(threadId, run.id);
          assert.equal(beforeClaim?.codexUsageHold?.token, token);
          assert.isTrue(yield* worker.runOnce());
          assert.equal((yield* projections.getRun(threadId, run.id))?.status, "running");

          // Replay the grant's pre-claim read without holding the thread lock during submission.
          const getRun = projections.getRun;
          let reads = 0;
          using _read = duringRace(projections, "getRun", (...args) =>
            ++reads === 1 ? Effect.succeed(beforeClaim) : getRun(...args),
          );
          assert.isTrue(Exit.isFailure(yield* Effect.exit(grant)));
          assert.isAtLeast(reads, 2);
        }
        assert.equal(providerStarts() - beforeStart, 1);
        assert.equal(
          (yield* projections.getRun(threadId, run.id))?.allowCodexCredits,
          grantWins ? true : undefined,
        );
      }).pipe(Effect.provide(Layer.merge(layerTest, NodeServices.layer))),
  );

  it.effect("decodes a snapshot with an unknown Codex reset using the old recovery schema", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:unknown-codex-reset");
      yield* orchestrator.dispatch({
        type: "thread.create",
        threadId,
        commandId: CommandId.make("command:unknown-codex-reset"),
        projectId: ProjectId.make("project:receipt-race"),
        title: "Unknown reset",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const thread = yield* projections.getThread(threadId);
      const now = yield* DateTime.now;
      const resetAt = DateTime.formatIso(DateTime.add(now, { minutes: 15 }));
      yield* sink.write({
        events: [
          {
            type: "thread.metadata-updated",
            id: EventId.make("unknown-codex-reset"),
            threadId,
            occurredAt: now,
            payload: {
              ...thread,
              limitRecovery: {
                runId: RunId.make("run:unknown-codex-reset"),
                resetUnknown: true,
                resetAt,
                autoResume: true,
              },
            },
          },
        ],
      });
      const snapshot = yield* projections.getShellSnapshot();
      const candidate = yield* encodeShellSnapshot({
        ...snapshot,
        projects: [],
      });
      const decoded = yield* decodeLegacyShellSnapshot(candidate);
      assert.equal(
        decoded.threads.find((row) => row.id === threadId)?.limitRecovery?.resetAt,
        resetAt,
      );
    }).pipe(Effect.provide(layerTest)),
  );
}

function duringRace<S extends object, K extends keyof S>(service: S, key: K, run: S[K]) {
  const original = service[key];
  service[key] = run;
  return {
    [Symbol.dispose]() {
      service[key] = original;
    },
  };
}
