import type { RemoteDelegationFixtures } from "./RemoteDelegation.test.ts";
import { NodeHttpServer } from "@effect/platform-node";
import {
  CommandId,
  EventId,
  NodeId,
  MessageId,
  RuntimeRequestId,
  ProviderSessionId,
} from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerLinkingEnvironment, linkTo } from "./PeerLinks.testkit.ts";
import * as RemoteDelegation from "./RemoteDelegation.ts";

export function runRemoteDelegationForkSuite({
  makeBoxThread,
  serveBox,
  makeLaptop,
  seedParent,
  delegateToBox,
  taskResult,
  parentThreadId,
  boxRunId,
  boxProject,
  boxCodex,
  boxLaterRunId,
  box,
  boxQueuedRunId,
  laptop,
}: RemoteDelegationFixtures) {
  it.effect.each(["async", "wait"] as const)(
    "a linked question reaches the parent once in %s mode and clears before completion",
    (mode) =>
      Effect.scoped(
        Effect.gen(function* () {
          const thread = yield* makeBoxThread;
          const b = yield* serveBox(thread, [boxCodex]);
          const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
          const a = yield* makeLaptop(
            database,
            yield* SubscriptionRef.make<
              ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
            >([]),
          );
          yield* linkTo(a.links, b, "approval-required");
          yield* seedParent(a);
          const parent = yield* a.orchestrator.getThreadProjection(parentThreadId);
          const { modelSelection } = parent.runs[0]!;
          const waits = yield* Queue.unbounded<RuntimeRequestId | null | undefined>();
          const nodeId = NodeId.make("node:linked-question");
          yield* Ref.set(
            thread.afterLaunch,
            Effect.gen(function* () {
              const threadId = (yield* Ref.get(thread.launched))!;
              yield* a.orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make("command:create:linked-question"),
                threadId,
                projectId: boxProject,
                title: "Linked child",
                modelSelection,
                runtimeMode: "approval-required",
                interactionMode: "default",
                branch: null,
                worktreePath: null,
                createdBy: "agent",
                creationSource: "mcp",
                delegatedFrom: (yield* Ref.get(thread.delegatedFrom))!,
                linkOrigin: (yield* Ref.get(thread.linkOrigin))!,
              });
              const common = { threadId, runId: boxRunId, nodeId, occurredAt: yield* DateTime.now };
              yield* a.sink.write({
                events: [
                  {
                    ...common,
                    id: EventId.make("event:box-node"),
                    type: "node.updated",
                    payload: {
                      ...parent.nodes[0]!,
                      id: nodeId,
                      threadId,
                      runId: boxRunId,
                      rootNodeId: nodeId,
                      providerThreadId: null,
                    },
                  },
                  {
                    ...common,
                    id: EventId.make("event:box-run"),
                    type: "run.updated",
                    payload: {
                      ...parent.runs[0]!,
                      id: boxRunId,
                      threadId,
                      rootNodeId: nodeId,
                      providerThreadId: null,
                      userMessageId: MessageId.make("message:box"),
                    },
                  },
                ],
              });
              yield* Ref.set(thread.real, {
                ...a.threads,
                waitForThread: (input) =>
                  Queue.offer(waits, input.knownQuestionId).pipe(
                    Effect.andThen(a.threads.waitForThread(input)),
                  ),
              });
            }).pipe(Effect.orDie),
          );
          const waiting = yield* a
            .call("delegate_task", {
              task: "Check the color",
              mode,
              target: {
                environmentId: box.environmentId,
                providerInstanceId: modelSelection.instanceId,
                model: modelSelection.model,
              },
              clientRequestId: "linked-question",
            })
            .pipe(Effect.forkChild);
          expect(yield* Queue.take(waits)).toBeNull();
          const threadId = (yield* Ref.get(thread.launched))!;
          const requestId = RuntimeRequestId.make("question:box");
          const now = yield* DateTime.now;
          const question = (status: "pending" | "resolved") =>
            a.sink.write({
              events: [
                {
                  type: "runtime-request.updated",
                  id: EventId.make("event:box-question:" + status),
                  threadId,
                  runId: boxRunId,
                  nodeId,
                  occurredAt: now,
                  payload: {
                    id: requestId,
                    nodeId,
                    providerTurnId: null,
                    nativeRequestRef: null,
                    kind: "user_input",
                    status,
                    responseCapability: {
                      type: "live",
                      providerSessionId: ProviderSessionId.make("session:box"),
                    },
                    createdAt: now,
                    resolvedAt: status === "pending" ? null : now,
                  },
                },
              ],
            });
          yield* question("pending");
          expect(yield* Queue.take(waits)).toBe(requestId);
          const receipt = yield* Fiber.join(waiting);
          expect(receipt.isError).toBe(false);
          if (mode === "wait")
            expect(receipt.structuredContent).toMatchObject({
              hasPendingQuestion: true,
              waitTimedOut: false,
            });
          const { taskId } = receipt.structuredContent as { taskId: NodeId };
          const status = () =>
            a.call("task_status", { taskId }).pipe(Effect.map((r) => r.structuredContent));
          expect(yield* status()).toMatchObject({
            hasPendingQuestion: true,
            remoteChild: { threadId },
          });
          const current = yield* a.orchestrator.getThreadProjection(parentThreadId);
          const notices = current.messages.filter(
            (m) => m.notification?.source.kind === "delegated_task",
          );
          expect(current.runtimeRequests).toHaveLength(0);
          expect(notices).toHaveLength(mode === "async" ? 1 : 0);
          if (mode === "async") expect(notices[0]?.text).toContain(requestId);
          yield* question("resolved");
          expect(yield* Queue.take(waits)).toBeNull();
          expect(yield* status()).toMatchObject({ hasPendingQuestion: false, status: "running" });
          const cleared = yield* a.orchestrator.getThreadProjection(parentThreadId);
          expect(
            cleared.runs.some(
              (run) => run.status === "queued" && run.userMessageId === notices[0]?.id,
            ),
          ).toBe(false);
        }),
      ).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

  it.effect("a task whose thread there still runs background work reports its later turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const polls = yield* Queue.unbounded<number>();
        const nextPoll = yield* Queue.unbounded<void>();
        const a = yield* makeLaptop(database, offers).pipe(
          Effect.provideService(RemoteDelegation.LaterTurnPoll, (attempt) =>
            Queue.offer(polls, attempt).pipe(Effect.andThen(Queue.take(nextPoll))),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);

        // The run there ends while the check it started keeps running.
        yield* Ref.set(thread.backgroundWork, [
          { taskId: "check", kind: "command", description: "vp run check:changed" },
        ]);
        yield* Ref.set(thread.reply, "The check is still running; I'll report when it exits.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "completed",
          result: "The check is still running; I'll report when it exits.",
          backgroundWork: [{ kind: "command", description: "vp run check:changed" }],
        });

        // While the check runs there, each look waits longer than the last.
        expect(yield* Queue.take(polls)).toBe(0);
        yield* Queue.offer(nextPoll, undefined);
        expect(yield* Queue.take(polls)).toBe(1);
        // The check's end wakes the thread there, and that later turn reaches the parent here.
        yield* Ref.set(thread.backgroundWork, []);
        yield* Ref.set(thread.laterReply, "The check passed.");
        yield* Deferred.succeed(thread.laterFinished, undefined);
        yield* Queue.offer(nextPoll, undefined);
        const followup = yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentThreadId,
            afterSequence: 0,
            eventType: "subagent.updated",
          })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.id !== delegated.taskId &&
                stored.event.payload.result !== null,
            ),
            Stream.runHead,
            Effect.map((stored) =>
              Option.isSome(stored) && stored.value.event.type === "subagent.updated"
                ? stored.value.event.payload
                : undefined,
            ),
          );
        expect(followup).toMatchObject({ status: "completed", result: "The check passed." });
        expect(followup?.remoteChild?.runId).toBe(boxLaterRunId);
        const source = (yield* a.orchestrator.getThreadProjection(parentThreadId)).subagents.find(
          (task) => task.id === delegated.taskId,
        );
        expect(source?.remoteChild?.stoppedThere).toBe(true);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

  it.effect.each([
    { order: "sent", queuedFirst: false },
    { order: "recorded out of order", queuedFirst: true },
    {
      order: "older receipt arrives after settlement",
      queuedFirst: true,
      settleBeforeOlderReceipt: true,
    },
    { order: "recorded out of order with an older peer", queuedFirst: true, receiptOrder: false },
  ])(
    "both remote sends share a task that returns the latest linked reply ($order)",
    ({ queuedFirst, settleBeforeOlderReceipt = false, receiptOrder = true }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const thread = yield* makeBoxThread;
          const b = yield* serveBox(thread);
          const offers = yield* SubscriptionRef.make<
            ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
          >([]);
          const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
          const a = yield* makeLaptop(database, offers);
          yield* a.remote.start();
          yield* linkTo(a.links, b, "full-access");
          yield* seedParent(a);
          const delegated = yield* delegateToBox(a);
          yield* Ref.set(thread.reply, "All green.");
          yield* Ref.set(thread.status, "completed");
          yield* Deferred.succeed(thread.finished, undefined);
          yield* taskResult(a, delegated.taskId);

          const sendFollowUp = a.call("t3_thread_send", {
            environmentId: box.environmentId,
            threadId: delegated.remoteChild.threadId,
            message: "Now run the slow suite too.",
          });
          const sendQueued = a.call("t3_thread_send", {
            environmentId: box.environmentId,
            threadId: delegated.remoteChild.threadId,
            message: "Then the flaky suite.",
            mode: "queue",
          });
          yield* Ref.set(thread.queueHeld, true);
          yield* Ref.set(thread.receiptOrder, receiptOrder);
          const [first, second] = queuedFirst
            ? [sendQueued, sendFollowUp]
            : [sendFollowUp, sendQueued];
          const firstSent = yield* first;
          expect(firstSent).toMatchObject({ isError: false });
          const taskId = (firstSent.structuredContent as { taskId: NodeId }).taskId;
          const readTask = () =>
            a.orchestrator
              .getThreadRecords(parentThreadId, ["subagents"], { subagentIds: [taskId] })
              .pipe(Effect.map(({ subagents }) => subagents[0]));
          expect((yield* readTask())?.status).toBe(queuedFirst ? "idle" : "running");
          const finish = Effect.gen(function* () {
            yield* Ref.set(thread.laterReply, "The slow suite passes too.");
            yield* Deferred.succeed(thread.laterFinished, undefined);
            yield* Ref.set(thread.queuedReply, "The flaky suite passes.");
            yield* Deferred.succeed(thread.queuedStarted, undefined);
            yield* Deferred.succeed(thread.queuedFinished, undefined);
            expect(yield* taskResult(a, taskId)).toMatchObject({
              status: "completed",
              result: "The flaky suite passes.",
            });
          });
          if (settleBeforeOlderReceipt) yield* finish;

          const secondSent = yield* second;
          expect(secondSent).toMatchObject({ isError: false });
          expect(secondSent.structuredContent).toMatchObject({ taskId });
          expect(yield* readTask()).toMatchObject({
            status: settleBeforeOlderReceipt ? "completed" : "idle",
            remoteChild: { runId: boxQueuedRunId },
            prompt: "Then the flaky suite.",
          });
          if (!settleBeforeOlderReceipt) yield* finish;
          const { subagents } = yield* a.orchestrator.getThreadRecords(parentThreadId, [
            "subagents",
          ]);
          expect(subagents.map((task) => task.id)).toEqual([delegated.taskId, taskId]);
        }),
      ).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

  it.effect.each([
    {
      restarted: "follow-up",
      of: boxLaterRunId,
      laterReply: "Running the slow suite…",
      restartReply: "The slow suite passes too.",
      queuedReply: "The flaky suite passes.",
    },
    {
      restarted: "queued",
      of: boxQueuedRunId,
      laterReply: "The slow suite passes too.",
      restartReply: "The flaky suite passes.",
      queuedReply: "Running the flaky suite…",
    },
  ])(
    "the shared remote task follows the settled reply when the $restarted run is restarted",
    ({ of, laterReply, restartReply, queuedReply }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const thread = yield* makeBoxThread;
          const b = yield* serveBox(thread);
          const offers = yield* SubscriptionRef.make<
            ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
          >([]);
          const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
          const a = yield* makeLaptop(database, offers);
          yield* a.remote.start();
          yield* linkTo(a.links, b, "full-access");
          yield* seedParent(a);
          const delegated = yield* delegateToBox(a);
          yield* Ref.set(thread.reply, "All green.");
          yield* Ref.set(thread.status, "completed");
          yield* Deferred.succeed(thread.finished, undefined);
          yield* taskResult(a, delegated.taskId);

          const followUp = yield* a.call("t3_thread_send", {
            environmentId: box.environmentId,
            threadId: delegated.remoteChild.threadId,
            message: "Now run the slow suite too.",
          });
          yield* a.call("t3_thread_send", {
            environmentId: box.environmentId,
            threadId: delegated.remoteChild.threadId,
            message: "Then the flaky suite.",
            mode: "queue",
          });
          const followUpId = (followUp.structuredContent as { taskId: NodeId }).taskId;

          // The thread there settles on the queued run, after one of the two was restarted.
          yield* Ref.set(thread.laterReply, laterReply);
          yield* Ref.set(thread.queuedReply, queuedReply);
          yield* Ref.set(thread.restart, { of, reply: restartReply });
          yield* Deferred.succeed(thread.laterFinished, undefined);
          yield* Deferred.succeed(thread.queuedStarted, undefined);
          yield* Deferred.succeed(thread.queuedFinished, undefined);
          expect(yield* taskResult(a, followUpId)).toMatchObject({
            status: "completed",
            result: "The flaky suite passes.",
          });
        }),
      ).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

  it.effect(
    "startup retires duplicate remote tasks without waking the parent or stopping the peer",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const thread = yield* makeBoxThread;
          const b = yield* serveBox(thread);
          const offers = yield* SubscriptionRef.make<
            ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
          >([]);
          const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
          const linking = yield* layerLinkingEnvironment(laptop).pipe(Layer.build);
          const original = yield* Effect.scoped(
            Effect.gen(function* () {
              const before = yield* makeLaptop(database, offers, linking);
              yield* linkTo(before.links, b, "full-access");
              yield* seedParent(before);
              return yield* delegateToBox(before);
            }),
          );
          const after = yield* makeLaptop(database, offers, linking);
          const { subagents } = yield* after.threads.getThreadRecords(parentThreadId, [
            "subagents",
          ]);
          const source = subagents[0]!;
          const latestId = NodeId.make("node:newer");
          const now = DateTime.add(source.startedAt!, { seconds: 1 });
          // Replay the second open record an older server persisted for the same remote thread.
          yield* after.sink.write({
            commandId: CommandId.make("command:old-duplicate"),
            events: [
              {
                type: "subagent.updated",
                id: EventId.make("event:old-duplicate"),
                threadId: parentThreadId,
                nodeId: latestId,
                driver: source.driver,
                occurredAt: now,
                payload: { ...source, id: latestId, startedAt: now, updatedAt: now },
              },
            ],
          });
          yield* after.remote.start();
          expect(yield* taskResult(after, original.taskId)).toMatchObject({
            remoteChild: { stoppedThere: true },
            completionDelivery: { state: "disposed" },
          });
          expect(yield* after.projections.getOpenRemoteDelegatedTasks).toEqual([
            { parentThreadId, taskId: latestId },
          ]);
          expect(yield* SubscriptionRef.get(offers)).toEqual([]);
          expect(yield* Ref.get(thread.stops)).toEqual([]);
          yield* Ref.set(thread.reply, "Finished the queued work.");
          yield* Ref.set(thread.status, "completed");
          yield* Deferred.succeed(thread.finished, undefined);
          expect(yield* taskResult(after, latestId)).toMatchObject({
            result: "Finished the queued work.",
          });
        }),
      ).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );
}
