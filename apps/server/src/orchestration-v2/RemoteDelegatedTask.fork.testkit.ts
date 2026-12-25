import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";

export function runRemoteDelegatedTaskForkSuite<E, F>({
  layerTest,
  seedLiveParent,
  driver,
  modelSelection,
  remoteChild,
}: {
  layerTest: Layer.Layer<Orchestrator.OrchestratorV2 | EventSink.EventSinkV2, E>;
  seedLiveParent: (
    name: string,
  ) => Effect.Effect<
    { threadId: ThreadId; runId: RunId; rootNodeId: NodeId },
    F,
    Orchestrator.OrchestratorV2 | EventSink.EventSinkV2
  >;
  driver: ProviderDriverKind;
  modelSelection: { instanceId: ProviderInstanceId; model: string };
  remoteChild: { environmentId: EnvironmentId; threadId: ThreadId; label: string };
}) {
  it.layer(layerTest)("a delegated task in a linked environment", (it) => {
    const overlappingFollowups = [
      "explicit",
      "follower",
      "follower with a newer parent run",
      "newer explicit already settled",
    ] as const;

    // The thread there settled with FYIs it had not read; the parent learns the count from
    // the completion while the result stays the reply there verbatim.
    it.effect("records the unread FYI count a linked child reported at completion", () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const parent = yield* seedLiveParent("unread-fyis");
        yield* orchestrator.dispatch({
          type: "delegated_task.remote.request",
          commandId: CommandId.make("command:remote-delegate:unread-fyis"),
          parentThreadId: parent.threadId,
          parentRunId: parent.runId,
          parentNodeId: parent.rootNodeId,
          task: "Run a check.",
          driver: ProviderDriverKind.make("remote"),
          modelSelection,
          remoteChild,
        });
        const task = (yield* orchestrator.getThreadProjection(parent.threadId)).subagents[0]!;
        const complete = (attempt: string) =>
          orchestrator.dispatch({
            type: "delegated_task.remote.complete",
            commandId: CommandId.make(`command:result:unread-fyis:${attempt}`),
            parentThreadId: parent.threadId,
            taskId: task.id,
            status: "completed",
            result: "All green.",
            stoppedThere: "ran-out",
            unreadFyiCount: 2,
          });
        yield* complete("first");
        // A repeated follower report records nothing new.
        yield* complete("again").pipe(Effect.ignore);
        const [settled] = (yield* orchestrator.getThreadProjection(parent.threadId)).subagents;
        assert.equal(settled?.status, "completed");
        assert.equal(settled?.result, "All green.");
        assert.equal(settled?.unreadFyiCount, 2);
      }),
    );

    it.effect("records no later turn for a task that owes a stop there", () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const parent = yield* seedLiveParent("followup-after-stop");
        yield* orchestrator.dispatch({
          type: "delegated_task.remote.request",
          commandId: CommandId.make("command:remote-delegate:followup-after-stop"),
          parentThreadId: parent.threadId,
          parentRunId: parent.runId,
          parentNodeId: parent.rootNodeId,
          task: "Run a check.",
          driver: ProviderDriverKind.make("remote"),
          modelSelection,
          remoteChild,
        });
        const task = (yield* orchestrator.getThreadProjection(parent.threadId)).subagents[0]!;
        yield* orchestrator.dispatch({
          type: "delegated_task.remote.complete",
          commandId: CommandId.make("command:result:followup-after-stop"),
          parentThreadId: parent.threadId,
          taskId: task.id,
          status: "completed",
          result: "The check is still running.",
          backgroundWork: [{ kind: "command", description: "vp run check:changed" }],
        });
        // A Stop here lands between the follower's look there and its follow-up.
        yield* orchestrator.dispatch({
          type: "delegated_task.remote.stop",
          commandId: CommandId.make("command:stop:followup-after-stop"),
          parentThreadId: parent.threadId,
          taskId: task.id,
        });
        const refused = yield* orchestrator
          .dispatch({
            type: "delegated_task.remote.followup",
            commandId: CommandId.make("command:followup:followup-after-stop"),
            parentThreadId: parent.threadId,
            taskId: task.id,
            remoteRunId: RunId.make("run:on-the-box-later"),
          })
          .pipe(Effect.flip);
        assert.equal(refused._tag, "OrchestratorDispatchError");
        const projection = yield* orchestrator.getThreadProjection(parent.threadId);
        assert.equal(projection.subagents.length, 1);
        assert.equal(projection.subagents[0]?.remoteChild?.stoppedThere, false);
        assert.equal(projection.subagents[0]?.remoteChild?.stopCount, 1);
      }),
    );

    it.effect.each(overlappingFollowups)(
      "records one remote follow-up when the %s records it first",
      (first) =>
        Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const parent = yield* seedLiveParent(`followup-overlap-${first}`);
          const request = {
            type: "delegated_task.remote.request" as const,
            parentThreadId: parent.threadId,
            parentRunId: parent.runId,
            parentNodeId: parent.rootNodeId,
            driver,
            modelSelection,
          };
          const projection = orchestrator.getThreadProjection(parent.threadId);
          yield* orchestrator.dispatch({
            ...request,
            commandId: CommandId.make(`command:original:${first}`),
            task: "Start a check.",
            remoteChild,
            completionWake: "settled_only",
          });
          const source = (yield* projection).subagents[0]!;
          yield* orchestrator.dispatch({
            type: "delegated_task.remote.complete",
            commandId: CommandId.make(`command:initial-result:${first}`),
            parentThreadId: parent.threadId,
            taskId: source.id,
            status: "completed",
            result: "The check is running.",
            backgroundWork: [{ kind: "command", description: "vp run check:changed" }],
          });

          const runId = RunId.make("run:on-the-box-later");
          const lateFollower = first === "newer explicit already settled";
          const explicitFirst = first === "explicit" || lateFollower;
          const explicit = orchestrator.dispatch({
            ...request,
            commandId: CommandId.make(`command:explicit:${first}`),
            task: "Summarize the check.",
            remoteChild: { ...remoteChild, runId, runRequestedAt: "2026-12-09T04:00:02.000Z" },
            completionWake: "always",
          });
          const follower = orchestrator.dispatch({
            type: "delegated_task.remote.followup",
            commandId: CommandId.make(`command:follower:${first}`),
            parentThreadId: parent.threadId,
            taskId: source.id,
            remoteRunId: lateFollower ? RunId.make("run:older-on-the-box") : runId,
            remoteRunRequestedAt: lateFollower
              ? "2026-12-09T04:00:01.000Z"
              : "2026-12-09T04:00:02.000Z",
          });
          if (first === "follower with a newer parent run") {
            const sink = yield* EventSink.EventSinkV2;
            const before = yield* projection;
            const owner = before.runs.find((run) => run.id === parent.runId)!;
            const root = before.nodes.find((node) => node.id === parent.rootNodeId)!;
            const now = yield* DateTime.now;
            const newRunId = RunId.make("run:next-owner");
            const newRootId = NodeId.make("node:next-owner");
            yield* sink.write({
              commandId: CommandId.make("command:next-owner"),
              events: [
                {
                  id: EventId.make("event:next-owner-node"),
                  type: "node.updated",
                  threadId: parent.threadId,
                  runId: newRunId,
                  nodeId: newRootId,
                  occurredAt: now,
                  payload: { ...root, id: newRootId, rootNodeId: newRootId, runId: newRunId },
                },
                {
                  id: EventId.make("event:next-owner-run"),
                  type: "run.updated",
                  threadId: parent.threadId,
                  runId: newRunId,
                  nodeId: newRootId,
                  occurredAt: now,
                  payload: {
                    ...owner,
                    id: newRunId,
                    ordinal: owner.ordinal + 1,
                    rootNodeId: newRootId,
                    userMessageId: MessageId.make("message:next-owner"),
                  },
                },
              ],
            });
          }
          yield* explicitFirst ? explicit : follower;
          const recorded = (yield* projection).subagents.find((task) => task.id !== source.id)!;
          const complete = orchestrator.dispatch({
            type: "delegated_task.remote.complete",
            commandId: CommandId.make(`command:followup-result:${first}`),
            parentThreadId: parent.threadId,
            taskId: recorded.id,
            status: "completed",
            result: "The check passed.",
            stoppedThere: "ran-out",
          });
          if (first !== "explicit") yield* complete;
          yield* explicitFirst ? follower : explicit;
          if (first === "explicit") yield* complete;

          const final = yield* projection;
          assert.lengthOf(final.subagents, 2);
          assert.equal(
            final.subagents.find((task) => task.id === source.id)?.remoteChild?.stoppedThere,
            true,
          );
          const later = final.subagents.find((task) => task.id === recorded.id);
          assert.equal(later?.remoteChild?.runId, runId);
          assert.equal(later?.prompt, "Summarize the check.");
          assert.equal(later?.result, "The check passed.");
          assert.deepEqual(
            final.runs.find((run) => run.id === recorded.runId)?.delegatedCompletion?.delivery
              ?.taskIds,
            [recorded.id],
          );
          const item = final.turnItems.find(
            (item) => item.type === "subagent" && item.subagentId === recorded.id,
          );
          assert.equal(item?.type === "subagent" ? item.prompt : undefined, later?.prompt);
        }),
    );
  });
}
