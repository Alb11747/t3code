import type { ProjectServiceDeletionFixtures } from "./ProjectService.deletion.test.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  RunId,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { userFacingDispatchErrorMessage } from "../orchestration-v2/UserFacingErrors.ts";
import * as ProjectService from "./ProjectService.ts";

export function runProjectServiceDeletionForkSuite({
  seedProject,
  nativeThreadCreated,
  layerServices,
  layerDatabase,
}: ProjectServiceDeletionFixtures) {
  it.effect(
    "blocks removal until a delegated descendant stops and rejects its late self-continuation",
    () =>
      Effect.gen(function* () {
        const a = ProjectId.make("project:owner");
        const b = ProjectId.make("project:destination");
        yield* seedProject(a);
        yield* seedProject(b);
        const parent = nativeThreadCreated(a, ThreadId.make("owner"));
        const child = nativeThreadCreated(b, ThreadId.make("child"));
        const nested = nativeThreadCreated(b, ThreadId.make("nested"));
        const { occurredAt } = parent;
        const { providerInstanceId } = parent.payload;
        const completedTask = (threadId: ThreadId, childThreadId: ThreadId) => ({
          id: EventId.make(`delegated:${childThreadId}`),
          type: "subagent.updated" as const,
          threadId,
          occurredAt,
          payload: {
            id: NodeId.make(`task:${childThreadId}`),
            threadId,
            runId: null,
            parentNodeId: NodeId.make("root"),
            origin: "app_owned" as const,
            createdBy: "agent" as const,
            driver: ProviderDriverKind.make("codex"),
            providerInstanceId,
            providerThreadId: null,
            childThreadId,
            nativeTaskRef: null,
            prompt: "Inspect",
            title: null,
            model: null,
            status: "completed" as const,
            result: "Done",
            startedAt: occurredAt,
            completedAt: occurredAt,
            updatedAt: occurredAt,
          },
        });
        const sink = yield* EventSink.EventSinkV2;
        yield* sink.write({
          events: [
            parent,
            child,
            nested,
            completedTask(parent.threadId, child.threadId),
            completedTask(child.threadId, nested.threadId),
          ],
        });
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("self-send"),
          messageId: MessageId.make("self-message"),
          threadId: nested.threadId,
          senderThreadId: nested.threadId,
          text: "Continue",
          attachments: [],
          createdBy: "agent",
          creationSource: "mcp",
          dispatchMode: { type: "start_immediately" },
        });
        const [run] = (yield* orchestrator.getThreadProjection(nested.threadId)).runs;
        if (!run) return assert.fail("The self-sent message must start a run.");
        const service = yield* ProjectService.make.pipe(
          Effect.provideService(EventSink.EventSinkV2, {
            ...sink,
            claimProjectDeletion: (id) =>
              sink.claimProjectDeletion(id).pipe(
                Effect.tap(() =>
                  sink.write({
                    events: [
                      {
                        id: EventId.make("provider-started"),
                        type: "run.updated",
                        threadId: nested.threadId,
                        occurredAt,
                        payload: { ...run, status: "running" },
                      },
                    ],
                  }),
                ),
              ),
          }),
        );
        const input = { projectId: a, commandId: CommandId.make("delete-owner"), force: true };
        const refusal = yield* service.delete(input).pipe(Effect.flip);
        assert.include(refusal.message, nested.threadId);
        assert.include(refusal.message, "Stop");
        assert.equal(
          (yield* orchestrator.getThreadProjection(nested.threadId)).runs[0]?.status,
          "running",
        );
        yield* orchestrator.dispatch({
          type: "thread.stop",
          threadId: nested.threadId,
          commandId: CommandId.make("stop-nested"),
        });
        const retryEvent = {
          id: EventId.make("queued-before-delete"),
          type: "run.created" as const,
          threadId: nested.threadId,
          occurredAt,
          payload: {
            ...run,
            id: RunId.make("run:continuation"),
            ordinal: 2,
            status: "queued" as const,
          },
        };
        const unread = {
          ...retryEvent,
          id: EventId.make("unread-fyi"),
          payload: {
            ...retryEvent.payload,
            id: RunId.make("run:unread"),
            ordinal: 3,
            inboxOnly: true as const,
          },
        };
        yield* sink.write({ events: [unread] });
        const lateEvents = [
          retryEvent,
          {
            ...unread,
            id: EventId.make("promote-unread"),
            type: "run.updated" as const,
            payload: { ...unread.payload, inboxOnly: undefined },
          },
          {
            ...retryEvent,
            id: EventId.make("retry-before-delete"),
            type: "run.updated" as const,
            payload: { ...run, status: "preparing" as const },
          },
        ];
        let checkedDuringDeletion = false;
        const gated = yield* ProjectService.make.pipe(
          Effect.provideService(EventSink.EventSinkV2, {
            ...sink,
            commitCommand: (command) =>
              Effect.gen(function* () {
                // Replay the already-planned write after the guard's read, before any owner tombstone exists.
                for (const event of lateEvents) {
                  const rejected = yield* sink.write({ events: [event] }).pipe(Effect.flip);
                  assert.include(String(rejected.cause), "Cannot start delegated work in nested");
                }
                checkedDuringDeletion = true;
                return yield* sink.commitCommand(command);
              }),
          }),
        );
        yield* gated.delete(input);
        assert.isTrue(checkedDuringDeletion);
        const lateStart = yield* orchestrator
          .dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-after-removal"),
            messageId: MessageId.make("after-removal"),
            threadId: nested.threadId,
            text: "Continue",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "start_immediately" },
          })
          .pipe(Effect.flip);
        assert.include(userFacingDispatchErrorMessage(lateStart) ?? "", "Start a new thread");
        assert.isTrue(Option.isNone(yield* service.getById(a)));
        assert.isTrue(Option.isSome(yield* service.getById(b)));
        const survivor = yield* orchestrator.getThreadProjection(nested.threadId);
        assert.isNull(survivor.thread.deletedAt);
        assert.deepEqual(
          survivor.runs.map(({ id }) => id),
          [run.id, unread.payload.id],
        );
        assert.isTrue(survivor.runs[1]?.inboxOnly);
      }).pipe(
        Effect.provide(
          Layer.merge(
            layerServices.pipe(Layer.provideMerge(layerDatabase)),
            ProviderReplayHarness.layerWithRegistry(
              { name: "delete-owner" },
              ProviderAdapterRegistry.layerFromAdapters([
                {
                  instanceId: ProviderInstanceId.make("codex"),
                  driver: ProviderDriverKind.make("codex"),
                  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
                  planSelectionTransition: () =>
                    Effect.succeed({ type: "apply_on_next_turn" as const }),
                  openSession: () => Effect.die("The test runs without an effect worker."),
                } as ProviderAdapter.ProviderAdapter["Service"],
              ]),
              {
                databaseLayer: layerDatabase,
                runEffectWorker: false,
              },
            ),
          ),
        ),
      ),
  );
}
