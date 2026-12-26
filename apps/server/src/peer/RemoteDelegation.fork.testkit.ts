import type { RemoteDelegationFixtures } from "./RemoteDelegation.test.ts";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { CommandId, EventId, NodeId, RunId } from "@t3tools/contracts/baseSchemas";
import type { OrchestratorMcpRunStartOutcome } from "@t3tools/contracts/orchestratorMcp";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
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
import * as TestClock from "effect/testing/TestClock";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { isStartAccountNoticeId } from "../orchestration-v2/StartAccountNotice.fork.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerLinkingEnvironment, linkTo } from "./PeerLinks.testkit.ts";
import * as RemoteDelegation from "./RemoteDelegation.ts";

export function runRemoteDelegationForkSuite({
  makeBoxThread,
  serveBox,
  makeLaptop,
  seedParent,
  delegateToBox,
  setupDelegation,
  taskResult,
  parentThreadId,
  boxLaterRunId,
  box,
  boxQueuedRunId,
  laptop,
}: RemoteDelegationFixtures) {
  it.effect("pins cancellation to one remote run across retries and link loss", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const boxRunId = RunId.make("run:box");
        const { taskId } = yield* delegateToBox(a);
        const cancel = (expectedRunId: RunId) => a.call("task_cancel", { taskId, expectedRunId });
        expect((yield* cancel(boxLaterRunId)).isError).toBe(true);
        for (let i = 0; i < 2; i++) {
          const result = yield* cancel(boxRunId);
          expect(result.isError).toBe(false);
          expect(result.structuredContent).toEqual({
            taskId,
            runId: boxRunId,
            status: "cancel_requested",
          });
        }
        yield* a.links.unlink(box.environmentId);
        expect((yield* cancel(boxRunId)).isError).toBe(true);
        expect(yield* Ref.get(thread.stops)).toEqual(["interrupt"]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );

  // An older T3 Code drops the settings it does not know, so the call would seem to have set them.
  it.effect("sends newer settings only to an environment that says it keeps them", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread, undefined, undefined, { capabilitiesFail: true });
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const a = yield* makeLaptop(database, offers);
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const { environmentId } = box;
        const delegate = (settings: object) =>
          a.call("delegate_task", {
            task: "Run the suite on the box.",
            target: { environmentId, ...settings },
          });
        for (const settings of [
          { compactionLimits: { autoCompact: 300_000 } },
          { codexFunding: "allow-credits" },
          { codexFunding: "inherit" },
          { codexQuotaWait: "until-reset" },
        ]) {
          expect((yield* delegate(settings)).isError).toBe(true);
          expect(yield* Ref.get(thread.launched)).toBeNull();
        }
        expect((yield* delegate({})).isError).toBe(false);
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

  it.effect("an answer from the run after the thread's own task is delivered once", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const thread = yield* makeBoxThread;
        const b = yield* serveBox(thread);
        const offers = yield* SubscriptionRef.make<
          ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
        >([]);
        const database = yield* SqlitePersistence.layerMemory.pipe(Layer.build);
        const polls = yield* Queue.unbounded<number>();
        const a = yield* makeLaptop(database, offers).pipe(
          Effect.provideService(RemoteDelegation.LaterTurnPoll, (attempt) =>
            Queue.offer(polls, attempt).pipe(Effect.andThen(Effect.never)),
          ),
        );
        yield* linkTo(a.links, b, "full-access");
        yield* seedParent(a);
        const delegated = yield* delegateToBox(a);

        // The run there delegates a review; the run the review wakes answers and leaves a server up.
        yield* Ref.set(thread.nested, true);
        yield* Ref.set(thread.reply, "Started a review; I will answer when it reports.");
        yield* Ref.set(thread.status, "completed");
        yield* Deferred.succeed(thread.finished, undefined);
        yield* Deferred.await(thread.nestedWaiting);
        yield* Ref.set(thread.backgroundWork, [
          { taskId: "dev", kind: "command", description: "vp run dev" },
        ]);
        yield* Ref.set(thread.laterReply, "The review passed. The dev server is still up.");
        yield* Deferred.succeed(thread.nestedSettled, undefined);
        expect(yield* taskResult(a, delegated.taskId)).toMatchObject({
          status: "completed",
          result: "The review passed. The dev server is still up.",
          backgroundWork: [{ kind: "command", description: "vp run dev" }],
        });

        const next = yield* Effect.raceFirst(
          Queue.take(polls).pipe(Effect.as("keeps watching" as const)),
          a.orchestrator
            .streamStoredEventsFrom({
              threadId: parentThreadId,
              afterSequence: 0,
              eventType: "subagent.updated",
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id !== delegated.taskId,
              ),
              Stream.runHead,
              Effect.as("reports it again" as const),
            ),
        );
        expect(next).toBe("keeps watching");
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
            yield* Deferred.succeed(thread.queuedStarted, "started");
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
          yield* Deferred.succeed(thread.queuedStarted, "started");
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

  it.effect("a linked start names a wrong account to the caller once the machine there knows", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const max = "max@example.com (Max 5x)";
        const pro = "pro@example.com (Pro)";
        const account = (routerAlias: string, email: string, plan: string) => ({
          routerAlias,
          email,
          plan,
          driver: "claudeAgent",
        });
        // Once: a later jump would time out the connection the follower opens after the call.
        const passWait = yield* Effect.yieldNow.pipe(
          Effect.andThen(TestClock.adjust("3 seconds")),
          Effect.provideService(Clock.Clock, yield* Clock.Clock),
          Effect.cached,
        );
        const { a } = yield* setupDelegation({
          box: {
            accounts: {
              launchChoice: ({ instanceId, stall = true }) =>
                Effect.succeed({
                  sourceId: UsageLimitSourceId.make("hub"),
                  account: RouterAccountAlias.make("account-1111111111111111"),
                  stall,
                  instanceId,
                }),
              // The machine there asks again each second until its wait ends.
              serving: ({ requested }) =>
                Effect.succeed({
                  serving: null,
                  requested: requested === undefined ? undefined : max,
                }).pipe(Effect.tap(() => Effect.forkDetach(passWait))),
              state: () =>
                Effect.succeed({
                  accounts: [
                    account("account-1111111111111111", "max@example.com", "Max 5x"),
                    account("account-2222222222222222", "pro@example.com", "Pro"),
                  ],
                  next: null,
                  owner: null,
                } as never),
              preview: () => Effect.succeed({ current: "account-2222222222222222" } as never),
            },
          },
        });
        const started = yield* a.call("delegate_task", {
          task: "Run the full suite on the box.",
          target: { environmentId: box.environmentId, account: "max@example.com" },
          mode: "async",
        });
        expect(started.isError).toBe(false);
        const { startOutcome } = started.structuredContent as {
          startOutcome: OrchestratorMcpRunStartOutcome;
        };
        expect(startOutcome).toMatchObject({ account: { serving: null, requested: max } });
        expect(startOutcome.reason).toContain("Its account is not known yet. T3 messages you");
        const notice = yield* a.orchestrator
          .streamStoredEventsFrom({
            threadId: parentThreadId,
            afterSequence: 0,
            eventType: "message.updated",
          })
          .pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "message.updated" && isStartAccountNoticeId(event.payload.id),
            ),
            Stream.runHead,
            Effect.forkChild,
          );
        yield* TestClock.adjust("2 seconds");
        const received = Option.getOrThrow(yield* Fiber.join(notice)).event;
        expect(received.type === "message.updated" && received.payload.text).toContain(
          `runs on ${pro}, not on the ${max} you asked for`,
        );
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
  );
}
