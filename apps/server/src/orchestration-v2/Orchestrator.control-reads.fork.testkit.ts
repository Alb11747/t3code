import * as Schema from "effect/Schema";
import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  MessageId,
  EventId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  type RunId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  type OrchestrationV2DomainEvent,
  TIMED_IDLE_COMPACTION_MESSAGE_PREFIX,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { CompactionLimitsPatch } from "@t3tools/contracts/compactionLimits.fork";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ServerConfig } from "../config.ts";
import * as IssueWatchService from "../issueWatch/IssueWatchService.fork.ts";
import { ServerActivation } from "../serverActivation.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as DelegatedTaskQuestionReactor from "./DelegatedTaskQuestionReactor.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectionReplay from "../../testkit/ProjectionReplay.ts";
import * as EventStore from "./EventStore.ts";
import * as ThreadSettlementService from "./ThreadSettlementService.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
type ControlLayer<E> = Layer.Layer<
  | Orchestrator.OrchestratorV2
  | ProjectionStore.ProjectionStoreV2
  | EffectOutbox.EffectOutboxV2
  | EventSink.EventSinkV2
  | SqlClient.SqlClient,
  E
>;

const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
export function runOrchestratorControlReadsForkSuite<E, S>({
  modelSelection,
  instanceId,
  adapter,
  layerTest,
  layerDatabase,
  makeTestLayer,
  completeAndSnoozeThread,
}: {
  modelSelection: { instanceId: ProviderInstanceId; model: string };
  instanceId: ProviderInstanceId;
  adapter: ProviderAdapter.ProviderAdapter["Service"];
  layerTest: ControlLayer<E>;
  layerDatabase: typeof SqlitePersistence.layerMemory;
  makeTestLayer: (
    wrap: undefined,
    adapter: ProviderAdapter.ProviderAdapter["Service"],
  ) => ControlLayer<E>;
  completeAndSnoozeThread: (
    name: string,
    minutes: number,
  ) => Effect.Effect<
    { threadId: ThreadId },
    S,
    Orchestrator.OrchestratorV2 | ProjectionStore.ProjectionStoreV2
  >;
}) {
  it.effect(
    "persists thread notes through metadata edits and projection rebuilds without changing history or starting effects",
    () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const maintenance = yield* ProjectionReplay.ProjectionReplay;
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const threadId = ThreadId.make("thread:context-note");
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create-context-note"),
          threadId,
          projectId: ProjectId.make("project:context-note"),
          title: "Original purpose",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("original-context-note-message"),
          threadId,
          messageId: MessageId.make("original-context-note-message"),
          text: "The original opening stays readable.",
          attachments: [],
          dispatchMode: { type: "defer_start" },
          createdBy: "user",
          creationSource: "web",
        });
        const original = yield* projections.getThreadProjection(threadId);
        const history = yield* projections.getTimelinePage(threadId, {
          view: "messages",
          afterPosition: -1,
          limit: 10,
        });
        for (const mode of ["prepend", "replace"] as const) {
          const commandId = CommandId.make(`set-context-note:${mode}`);
          const update = {
            text: "# Current coordinator",
            mode,
            author: { kind: "agent" as const, threadId },
          };
          const now = DateTime.formatIso(yield* DateTime.now);
          const result = yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId,
            threadId,
            contextNote: update,
          });
          assert.deepEqual(
            result.storedEvents.map((stored) => stored.event.type),
            ["thread.metadata-updated"],
          );
          assert.deepEqual(yield* outbox.listByCommandId(commandId), []);
          yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make(`rename-context-note:${mode}`),
            threadId,
            title: "Current purpose",
          });
          const rebuilt = yield* maintenance.rebuild;
          assert.isTrue(rebuilt.valid);
          const current = yield* projections.getThreadProjection(threadId);
          assert.deepEqual(current.thread.contextNote, { ...update, updatedAt: now });
          assert.deepEqual(current.messages, original.messages);
          assert.deepEqual(current.runs, original.runs);
          assert.deepEqual(current.turnItems, original.turnItems);
          assert.deepEqual(
            yield* projections.getTimelinePage(threadId, {
              view: "messages",
              afterPosition: -1,
              limit: 10,
            }),
            history,
          );
        }
        yield* orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("clear-context-note"),
          threadId,
          contextNote: null,
        });
        yield* maintenance.rebuild;
        assert.isNull((yield* projections.getThread(threadId)).contextNote);
      }).pipe(
        Effect.provide(
          Layer.merge(
            layerTest,
            ProjectionReplay.layer.pipe(
              Layer.provide(
                Layer.mergeAll(EventStore.layer, ProjectionStore.layer).pipe(
                  Layer.provide(NodeCrypto.layerDigest),
                  Layer.provideMerge(layerDatabase),
                ),
              ),
            ),
          ),
        ),
      ),
  );

  it.effect.each(["active", "thread.settle", "thread.archive", "thread.stop", "rewatch"] as const)(
    "delivers issue watch wakes only to active threads (%s)",
    (type) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = ThreadId.make(`thread:issue-watch-race:${type}`);
        const issue = {
          host: "github.com",
          repository: "acme/app",
          number: 7,
          url: "https://github.com/acme/app/issues/7",
        };
        const replacementWatch = {
          ...issue,
          startedAt: "2026-10-02T00:00:00.000Z",
          commentsThrough: "2026-10-02T00:10:00Z",
          commentIds: [42],
          wakes: 3,
        };
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`create-issue-watch-race:${type}`),
          threadId,
          projectId: ProjectId.make("project:issue-watch-race"),
          title: "Watch an issue",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });
        let closed = false;
        const watches = yield* IssueWatchService.make.pipe(
          Effect.provideService(ServerActivation, Effect.never),
          Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
          Effect.provideService(Orchestrator.OrchestratorV2, {
            ...orchestrator,
            // The user mutation commits after the watch's last read, before its wake acquires the lock.
            dispatch: (command) =>
              type === "active" ||
              command.type !== "thread.issue-watch.sync" ||
              command.wake === undefined
                ? orchestrator.dispatch(command)
                : Effect.gen(function* () {
                    if (type === "rewatch") {
                      yield* orchestrator.dispatch({
                        type: "thread.issue-watch.sync",
                        commandId: CommandId.make("unwatch-issue-watch-race"),
                        threadId,
                        ...issue,
                        watch: null,
                      });
                      yield* orchestrator.dispatch({
                        type: "thread.issue-watch.sync",
                        commandId: CommandId.make("rewatch-issue-watch-race"),
                        threadId,
                        ...issue,
                        watch: replacementWatch,
                      });
                    } else {
                      yield* orchestrator.dispatch({
                        type,
                        threadId,
                        commandId: CommandId.make(`stop-issue-watch-race:${type}`),
                      });
                    }
                    return yield* orchestrator.dispatch(command);
                  }),
          }),
          Effect.provide(
            Layer.mergeAll(
              ServerConfig.layerTest(process.cwd(), { prefix: "t3-issue-watch-race-" }),
              Layer.succeed(
                VcsProcess.VcsProcess,
                VcsProcess.VcsProcess.of({
                  run: (input) =>
                    Effect.succeed({
                      exitCode: 0 as VcsProcess.VcsProcessOutput["exitCode"],
                      stdout: encodeJson(
                        input.args.at(-1) === "user"
                          ? { login: "agent" }
                          : input.args.at(-1)?.includes("/comments?")
                            ? []
                            : {
                                state: closed ? "closed" : "open",
                                updated_at: "2026-10-01T00:00:00Z",
                              },
                      ),
                      stderr: "",
                      stdoutTruncated: false,
                      stderrTruncated: false,
                    }),
                }),
              ),
            ).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
          ),
        );
        yield* watches.watch(threadId, issue);
        assert.include((yield* projections.getThreadShell(threadId))?.pendingBackgroundTasks?.[0], {
          taskId: "issue-watch:github.com/acme/app#7",
          kind: "monitor",
          awaited: true,
        });
        closed = true;
        yield* watches.sweep;
        const projection = yield* projections.getThreadProjection(threadId);
        if (type === "active") {
          assert.lengthOf(projection.messages, 1);
          assert.include(projection.messages[0]?.text, "The issue was closed.");
          assert.equal(projection.messages[0]?.notification?.source.kind, "monitor");
          assert.lengthOf(projection.runs, 1);
          return;
        }
        assert.deepEqual(projection.messages, []);
        assert.deepEqual(projection.runs, []);
        if (type === "rewatch") {
          assert.deepEqual(projection.thread.issueWatches, [replacementWatch]);
        } else {
          if (type === "thread.settle") assert.equal(projection.thread.settledOverride, "settled");
          if (type === "thread.archive") assert.isNotNull(projection.thread.archivedAt);
          assert.deepEqual(projection.thread.issueWatches, []);
        }
      }).pipe(Effect.scoped, Effect.provide(layerTest)),
  );

  it.effect.each(["snooze", "settle"] as const)(
    "idle compaction keeps a %s that a sent message ends",
    (kept) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const { threadId } = yield* completeAndSnoozeThread(`idle-compact-${kept}`, 120);
        if (kept === "settle") {
          yield* orchestrator.dispatch({
            type: "thread.settle",
            commandId: CommandId.make("idle-compact-settle"),
            threadId,
          });
        }
        const state = Effect.map(projections.getThread(threadId), (thread) =>
          kept === "snooze" ? thread.snoozedUntil : thread.settledAt,
        );
        const before = yield* state;
        assert.ok(before);
        const compact = {
          type: "message.dispatch",
          threadId,
          text: "/compact",
          attachments: [],
          dispatchMode: { type: "defer_start" },
          createdBy: "agent",
        } as const;
        yield* orchestrator.dispatch({
          ...compact,
          commandId: CommandId.make("idle-compact"),
          messageId: MessageId.make("idle-compact"),
          creationSource: "server",
          idleCompaction: "beforeCacheExpires",
        });
        assert.deepEqual(yield* state, before);
        yield* orchestrator.dispatch({
          ...compact,
          commandId: CommandId.make("agent-compact"),
          messageId: MessageId.make("agent-compact"),
          creationSource: "mcp",
        });
        assert.isNull(yield* state);
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each([
    "no verifier",
    "unverified router",
    "direct",
    "warmOnlyRouter",
    "warmOnlyRouterWithoutDeadline",
  ] as const)("admission with no recorded cache expiry: %s", (refusal) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const { threadId } = yield* completeAndSnoozeThread("unverified-idle-router", 120);
      const read = projections.getThreadRecords(threadId, ["messages", "runs", "turnItems"]);
      const before = yield* read;
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("unverified-idle-router-compact"),
        messageId: MessageId.make("unverified-idle-router-compact"),
        threadId,
        text: "/compact",
        attachments: [],
        creationSource: "server",
        createdBy: "agent",
        dispatchMode: { type: "start_immediately" },
        idleCompaction: "beforeCacheExpires",
      });
      const after = yield* read;
      if (refusal === "warmOnlyRouterWithoutDeadline") {
        assert.lengthOf(after.messages, before.messages.length + 1);
        assert.lengthOf(after.runs, before.runs.length + 1);
      } else {
        assert.deepEqual(after.messages, before.messages);
        assert.deepEqual(after.runs, before.runs);
        const warning = after.turnItems.find((item) => item.type === "system_notice");
        assert.include(warning, { level: "warning", runId: null });
      }
    }).pipe(
      Effect.provide(
        makeTestLayer(undefined, {
          ...adapter,
          ...(refusal === "no verifier"
            ? {}
            : {
                idleCompactionRouting: () =>
                  Effect.succeed(
                    refusal === "unverified router" ? ("unavailable" as const) : refusal,
                  ),
              }),
        }),
      ),
    ),
  );

  it.effect("skips a retired Codex idle compaction left in the queue by an older server", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:old-codex-idle-compaction");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-old-idle-compaction"),
        threadId,
        projectId: ProjectId.make("project:old-idle-compaction"),
        title: "Legacy queue",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "agent",
        creationSource: "mcp",
        compactAfterIdle: "once",
      });
      const send = (id: string, text: string, mode: "start_immediately" | "queue_after_active") =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`command:${id}`),
          threadId,
          messageId: MessageId.make(id),
          text,
          attachments: [],
          dispatchMode: { type: mode },
          createdBy: "agent",
          creationSource: "server",
        });
      yield* send("message:first", "First turn", "start_immediately");
      const runs = () => projections.getThreadRecords(threadId, ["runs"]);
      const first = (yield* runs()).runs[0]!;
      yield* send(
        `${TIMED_IDLE_COMPACTION_MESSAGE_PREFIX}${threadId}:${first.id}`,
        "/compact",
        "queue_after_active",
      );
      yield* send("message:return", "Continue", "queue_after_active");
      const completedAt = yield* DateTime.now;
      yield* projections.apply({
        id: EventId.make("event:first-completed"),
        type: "run.updated",
        threadId,
        runId: first.id,
        occurredAt: completedAt,
        payload: { ...first, status: "completed", completedAt },
      });
      yield* orchestrator.dispatch({
        type: "queue.resume",
        commandId: CommandId.make("resume-old-idle-compaction"),
        threadId,
      });
      assert.deepEqual(
        (yield* runs()).runs.map((run) => run.status),
        ["completed", "cancelled", "starting"],
      );
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("stores an agent's auto-compact limit on the thread", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:auto-compact-limit");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-auto-compact-limit"),
        threadId,
        projectId: ProjectId.make("project:auto-compact-limit"),
        title: "Coordinator",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        compactionLimits: { reminder: 250_000, provider: 300_000 },
        branch: null,
        worktreePath: null,
        createdBy: "agent",
        creationSource: "mcp",
      });
      const saved = Effect.map(
        projections.getThread(threadId),
        (thread) => thread.compactionLimits,
      );
      assert.deepEqual(yield* saved, { reminder: 250_000, provider: 300_000 });
      const update = (
        step: string,
        change: { readonly compactionLimits: CompactionLimitsPatch } | { readonly title: string },
      ) =>
        orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make(`auto-compact-limit-${step}`),
          threadId,
          ...change,
        });
      yield* update("raise", { compactionLimits: { reminder: 400_000, autoCompact: "off" } });
      const raised = { reminder: 400_000, autoCompact: "off" as const, provider: 300_000 };
      assert.deepEqual(yield* saved, raised);
      // An unrelated metadata change keeps them.
      yield* update("title", { title: "Renamed" });
      assert.deepEqual(yield* saved, raised);
      yield* update("clear-provider", { compactionLimits: { provider: null } });
      assert.deepEqual(yield* saved, { reminder: 400_000, autoCompact: "off" });
      yield* update("clear", { compactionLimits: { reminder: null, autoCompact: null } });
      assert.deepEqual(yield* saved, {});
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("a one-shot compaction mark lasts until a run starts after it", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:compact-once");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-compact-once"),
        threadId,
        projectId: ProjectId.make("project:compact-once"),
        title: "Compact once",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const setCompaction = (step: string, value: boolean | null | "once") =>
        orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make(`compact-once-${step}`),
          threadId,
          compactBeforeCacheExpires: value,
        });
      const compactOnce = Effect.gen(function* () {
        const shell = yield* projections.getThreadShell(threadId);
        const fromProjection = ProjectionStore.threadShellFromProjection(
          yield* projections.getThreadProjection(threadId),
        );
        assert.equal(shell?.compactOnce, fromProjection.compactOnce);
        return shell?.compactOnce;
      });
      yield* setCompaction("always", true);
      yield* setCompaction("mark", "once");
      assert.equal((yield* projections.getThread(threadId)).compactBeforeCacheExpires, true);
      assert.equal(yield* compactOnce, true);
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("compact-once-reply"),
        threadId,
        messageId: MessageId.make("compact-once-reply"),
        text: "Keep the old API",
        attachments: [],
        dispatchMode: { type: "defer_start" },
        createdBy: "user",
        creationSource: "web",
      });
      // Waiting to start is not a reply yet.
      assert.equal(yield* compactOnce, true);
      yield* TestClock.adjust("1 second");
      const run = (yield* projections.getThreadProjection(threadId)).runs[0]!;
      const now = yield* DateTime.now;
      yield* projections.apply({
        id: EventId.make("compact-once-run-started"),
        type: "run.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: { ...run, status: "running", startedAt: now },
      });
      assert.equal(yield* compactOnce, false);
      yield* setCompaction("mark-again", "once");
      yield* setCompaction("never", false);
      assert.isNull((yield* projections.getThread(threadId)).compactOnceRequestedAt);
      const refused = yield* Effect.exit(setCompaction("refused", "once"));
      assert.equal(refused._tag, "Failure");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("a lead stays unread for its answer to the user, whatever agents run after it", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const threadId = ThreadId.make("thread:lead-answer");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-lead-answer"),
        threadId,
        projectId: ProjectId.make("project:lead-answer"),
        title: "Release lead",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        lead: true,
        branch: null,
        worktreePath: null,
        createdBy: "agent",
        creationSource: "mcp",
      });
      const update = (id: string, change: { lead?: boolean; leadOrderKey?: string }) =>
        orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make(`lead-answer-${id}`),
          threadId,
          ...change,
        });
      const send = (id: string, createdBy: "user" | "agent") =>
        Effect.gen(function* () {
          yield* TestClock.adjust("1 minute");
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`lead-answer-${id}`),
            threadId,
            messageId: MessageId.make(`lead-answer-${id}`),
            text: id,
            attachments: [],
            dispatchMode: { type: "defer_start" },
            createdBy,
            creationSource: createdBy === "user" ? "web" : "mcp",
          });
          return (yield* projections.getThreadProjection(threadId)).runs.at(-1)!;
        });
      const end = (
        run: { readonly id: RunId },
        status: "completed" | "cancelled",
        started = true,
      ) =>
        Effect.gen(function* () {
          yield* TestClock.adjust("1 minute");
          const now = yield* DateTime.now;
          const { runs } = yield* projections.getThreadProjection(threadId);
          yield* projections.apply({
            id: EventId.make(`lead-answer-end-${run.id}`),
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: {
              ...runs.find((candidate) => candidate.id === run.id)!,
              status,
              startedAt: started ? now : null,
              completedAt: now,
            },
          });
          return now;
        });
      const shells = Effect.gen(function* () {
        const shell = (yield* projections.getThreadShell(threadId))!;
        const { lead, leadOrderKey, latestUserMessageRun } =
          ProjectionStore.threadShellFromProjection(
            yield* projections.getThreadProjection(threadId),
          );
        assert.deepEqual(
          { lead, leadOrderKey, latestUserMessageRun },
          {
            lead: shell.lead,
            leadOrderKey: shell.leadOrderKey,
            latestUserMessageRun: shell.latestUserMessageRun,
          },
        );
        return shell;
      });

      const messageOf = Effect.fnUntraced(function* (run: { readonly userMessageId: MessageId }) {
        const { messages } = yield* projections.getThreadProjection(threadId);
        return messages.find((message) => message.id === run.userMessageId)!;
      });

      const report = yield* send("launch", "agent");
      yield* end(report, "completed");
      assert.isUndefined((yield* shells).latestUserMessageRun);
      const refused = yield* orchestrator
        .dispatch({
          type: "thread.mark-unread",
          commandId: CommandId.make("lead-answer-unread-early"),
          threadId,
        })
        .pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(refused));

      const question = yield* send("question", "user");
      assert.isNull((yield* shells).latestUserMessageRun?.completedAt);
      const answeredAt = yield* end(question, "completed");
      const laterReport = yield* send("worker-report", "agent");
      yield* end(laterReport, "completed");
      const answered = yield* shells;
      assert.deepEqual(answered.latestUserMessageRun, {
        status: "completed",
        sentAt: (yield* messageOf(question)).updatedAt,
        completedAt: answeredAt,
      });
      assert.notDeepEqual(answered.latestRunCompletedAt, answeredAt);
      yield* orchestrator.dispatch({
        type: "thread.visit",
        commandId: CommandId.make("lead-answer-visit"),
        threadId,
        visitedAt: DateTime.formatIso(yield* DateTime.now),
      });
      yield* orchestrator.dispatch({
        type: "thread.mark-unread",
        commandId: CommandId.make("lead-answer-unread"),
        threadId,
      });
      assert.deepEqual(
        (yield* shells).lastVisitedAt,
        DateTime.subtract(answeredAt, { milliseconds: 1 }),
      );

      // Cancelling a queued message brings back the answer before it.
      yield* TestClock.adjust("1 second");
      const queued = yield* send("queued", "user");
      assert.isNull((yield* shells).latestUserMessageRun?.completedAt);
      yield* end(queued, "cancelled", false);
      // The time goes back with it, while the thread's latest message stays the cancelled one.
      const restored = yield* shells;
      assert.deepEqual(restored.latestUserMessageRun, answered.latestUserMessageRun);
      assert.notDeepEqual(
        restored.latestUserAuthoredMessageAt,
        restored.latestUserMessageRun?.sentAt,
      );

      // A steer belongs to the run it joined.
      const active = yield* send("another-report", "agent");
      const steer = yield* send("steer", "user");
      const steerMessage = yield* messageOf(steer);
      yield* projections.apply({
        id: EventId.make("lead-answer-steered"),
        type: "message.updated",
        threadId,
        runId: active.id,
        occurredAt: yield* DateTime.now,
        payload: { ...steerMessage, runId: active.id },
      });
      yield* end(steer, "cancelled", false);
      assert.isNull((yield* shells).latestUserMessageRun?.completedAt);
      const steeredAt = yield* end(active, "completed");
      assert.deepEqual((yield* shells).latestUserMessageRun?.completedAt, steeredAt);

      // Marks and order organize the sidebar, so they are not activity.
      const { updatedAt } = yield* shells;
      yield* TestClock.adjust("1 minute");
      yield* update("order", { leadOrderKey: "a0" });
      assert.deepEqual((yield* shells).updatedAt, updatedAt);

      // The settlement sweep reads a slimmed payload, which has to keep the mark.
      const inAYear = DateTime.toEpochMillis(DateTime.add(updatedAt, { days: 365 }));
      const autoSettles = projections
        .getSettlementCandidates(threadId)
        .pipe(
          Effect.map((candidates) =>
            candidates.map((candidate) =>
              ThreadSettlementService.isAutoSettlementCandidate(candidate, inAYear),
            ),
          ),
        );
      assert.deepEqual(yield* autoSettles, [false]);
      yield* orchestrator.dispatch({
        type: "thread.settle",
        commandId: CommandId.make("lead-answer-settle"),
        threadId,
      });
      const settled = yield* shells;
      assert.deepEqual(
        [settled.settledOverride, settled.lead, settled.leadOrderKey],
        ["settled", true, "a0"],
      );
      yield* update("unmark", { lead: false });
      const unmarked = yield* shells;
      assert.isUndefined(unmarked.lead);
      assert.isUndefined(unmarked.leadOrderKey);
      assert.isUndefined(unmarked.latestUserMessageRun);

      // The run read looks messages up by thread and runs by key.
      yield* update("mark", { lead: true });
      const reads: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
      const observe: Statement.Transformer = (statement) => {
        const compiled = statement.compile();
        if (compiled[0].includes("latest_user_message_run_status")) reads.push(compiled);
        return Effect.succeed(statement);
      };
      yield* projections
        .getThreadShell(threadId)
        .pipe(Effect.provideService(Statement.CurrentTransformer, observe));
      assert.isNotEmpty(reads);
      for (const [query, params] of reads) {
        const plan = yield* sql.unsafe<{ detail: string }>(`EXPLAIN QUERY PLAN ${query}`, params);
        const details = plan.map(({ detail }) => detail);
        assert.isTrue(details.some((detail) => /^SEARCH answer .*\(run_id=\?\)/.test(detail)));
        assert.deepEqual(
          details.filter((detail) => /^SCAN (answer|asked|message|run)\b/.test(detail)),
          [],
        );
      }
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("a one-shot compaction mark ends when an earlier queued run starts after a steer", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:compact-once-order");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-compact-once-order"),
        threadId,
        projectId: ProjectId.make("project:compact-once"),
        title: "Compact once order",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      for (const step of ["queued", "steer"]) {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`compact-once-order-${step}`),
          threadId,
          messageId: MessageId.make(`compact-once-order-${step}`),
          text: step,
          attachments: [],
          dispatchMode: { type: "defer_start" },
          createdBy: "user",
          creationSource: "web",
        });
      }
      const start = (index: number, step: string) =>
        Effect.gen(function* () {
          const run = (yield* projections.getThreadProjection(threadId)).runs[index]!;
          const now = yield* DateTime.now;
          yield* projections.apply({
            id: EventId.make(`compact-once-order-start-${step}`),
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, status: "running", startedAt: now },
          });
        });
      // The later run (by ordinal) starts first, before the mark.
      yield* start(1, "steer");
      yield* TestClock.adjust("1 second");
      yield* orchestrator.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("compact-once-order-mark"),
        threadId,
        compactBeforeCacheExpires: "once",
      });
      assert.equal((yield* projections.getThreadShell(threadId))?.compactOnce, true);
      yield* TestClock.adjust("1 second");
      yield* start(0, "queued");
      const shell = yield* projections.getThreadShell(threadId);
      assert.equal(shell?.compactOnce, false);
      assert.equal(
        ProjectionStore.threadShellFromProjection(yield* projections.getThreadProjection(threadId))
          .compactOnce,
        false,
      );
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("stores each conversation's account move through a return to automatic routing", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:scoped-account-moves");
      const firstConversation = ProviderThreadId.make("provider-thread:first-move");
      const secondConversation = ProviderThreadId.make("provider-thread:second-move");
      const choice = {
        sourceId: UsageLimitSourceId.make("hub"),
        account: RouterAccountAlias.make("account-1111111111111111"),
        stall: false,
      };
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-scoped-account-moves"),
        threadId,
        projectId: ProjectId.make("project:account"),
        title: "Separate account moves",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const firstAt = "2026-11-14T00:00:00.000Z";
      const secondAt = "2026-11-15T00:00:00.000Z";
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make("move-first-account"),
        threadId,
        accountChoice: { ...choice, instanceId },
        accountMove: {
          providerThreadId: firstConversation,
          nativeThreadId: "first",
          movedAt: firstAt,
        },
      });
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make("move-second-account"),
        threadId,
        accountChoice: { ...choice, instanceId },
        accountMove: {
          providerThreadId: secondConversation,
          nativeThreadId: "second",
          movedAt: secondAt,
        },
      });
      const lateMove = {
        threadId,
        sourceId: choice.sourceId,
        account: choice.account,
        session: "second",
        sentAt: secondAt,
        expiresAt: "2026-11-21T00:00:00.000Z",
      };
      // Clearing a used move must not take away an account picked since.
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make("clear-replaced-account"),
        threadId,
        accountChoice: null,
        replaces: {
          ...choice,
          instanceId,
          movePin: { threadId, session: "second", sentAt: secondAt },
        },
      });
      assert.deepEqual((yield* projections.getThread(threadId)).accountChoice, {
        ...choice,
        instanceId,
      });
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make("clear-moved-account"),
        threadId,
        accountChoice: null,
        replaces: { ...choice, instanceId },
        lateMove,
      });
      assert.deepEqual((yield* projections.getThread(threadId)).accountLateMove, lateMove);
      const thread = yield* projections.getThread(threadId);
      assert.isNull(thread.accountChoice);
      assert.deepEqual(thread.accountMovedAtByProviderThread, {
        [firstConversation]: { first: firstAt },
        [secondConversation]: { second: secondAt },
      });
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("resolves a thread's account conversation without reading its history", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:account-conversation");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-account-conversation"),
        threadId,
        projectId: ProjectId.make("project:account"),
        title: "Long thread",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("start-account-conversation"),
        threadId,
        messageId: MessageId.make("message:account-conversation"),
        text: "Work",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const { thread } = yield* projections.getThreadProjection(threadId);
      const statements: Array<string> = [];
      const resolved = yield* orchestrator
        .resolveMessageProviderThread(threadId, modelSelection)
        .pipe(
          Effect.provideService(Statement.CurrentTransformer, (statement) => {
            statements.push(statement.compile()[0]);
            return Effect.succeed(statement);
          }),
        );
      assert.equal(resolved?.id, thread.activeProviderThreadId);
      // Composer account previews resolve this often; a long thread's runs and items are megabytes.
      assert.deepEqual(
        statements.filter((query) => /_projection_(runs|turn_items)\b/.test(query)),
        [],
      );
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("resolves the conversation past a schedule's session from a bounded read", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const sql = yield* SqlClient.SqlClient;
      const threadId = ThreadId.make("thread:account-after-schedule");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-account-after-schedule"),
        threadId,
        projectId: ProjectId.make("project:account"),
        title: "Daily check",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      for (const key of ["first", "old", "latest", "daily"]) {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`after-schedule:${key}`),
          threadId,
          messageId: MessageId.make(`after-schedule:${key}`),
          text: key,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
          ...(key === "daily"
            ? { freshContext: true, scheduledTaskId: ScheduledTaskId.make("task:daily") }
            : {}),
        });
        const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
        const run = runs.find((candidate) => candidate.status === "starting")!;
        yield* eventSink.write({
          events: [
            {
              id: EventId.make(`after-schedule:${key}:completed`),
              type: "run.updated",
              threadId,
              runId: run.id,
              occurredAt: run.requestedAt,
              payload: {
                ...run,
                status: "completed",
                startedAt: run.requestedAt,
                completedAt: run.requestedAt,
              },
            },
          ],
        });
      }
      const { thread, runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const main = runs.find((run) => run.ordinal === 1)!.providerThreadId;
      assert.notEqual(thread.activeProviderThreadId, main);
      // Unreadable, so reading the whole history fails the lookup.
      yield* sql`UPDATE orchestration_v2_projection_runs SET payload_json = '{}'
        WHERE thread_id = ${threadId} AND ordinal = 2`;
      const resolved = yield* orchestrator.resolveMessageProviderThread(threadId, modelSelection);
      assert.equal(resolved?.id, main);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("routes a delegated child independently unless launch selects an account", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const parentThreadId = ThreadId.make("thread:account-parent");
      const waiting = {
        sourceId: UsageLimitSourceId.make("hub"),
        account: RouterAccountAlias.make("account-1111111111111111"),
        stall: true,
        instanceId,
      };
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-account-parent"),
        threadId: parentThreadId,
        projectId: ProjectId.make("project:account"),
        title: "Parent waiting for its account",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make("account-parent-choice"),
        threadId: parentThreadId,
        accountChoice: waiting,
        accountMovedAt: "2026-11-14T00:00:00.000Z",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("start-account-parent"),
        threadId: parentThreadId,
        messageId: MessageId.make("message:account-parent"),
        text: "Delegate three tasks",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const { runs, thread } = yield* projections.getThreadProjection(parentThreadId);
      const parentRun = runs[0]!;
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make("account-parent-scoped-move"),
        threadId: parentThreadId,
        accountChoice: waiting,
        accountMove: {
          providerThreadId: thread.activeProviderThreadId!,
          nativeThreadId: "parent",
          movedAt: "2026-11-15T00:00:00.000Z",
        },
      });
      const own = { ...waiting, account: RouterAccountAlias.make("account-2222222222222222") };
      const cases = [
        { name: "none", expected: null },
        { name: "automatic", accountChoice: null, expected: null },
        { name: "own", accountChoice: own, expected: own },
      ] as const;
      for (const entry of cases) {
        yield* orchestrator.dispatch({
          type: "delegated_task.request",
          commandId: CommandId.make(`delegate-account-${entry.name}`),
          parentThreadId,
          parentRunId: parentRun.id,
          parentNodeId: parentRun.rootNodeId!,
          task: `Task ${entry.name}`,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          ...("accountChoice" in entry ? { accountChoice: entry.accountChoice } : {}),
          createdBy: "agent",
          creationSource: "mcp",
        });
      }
      const { subagents } = yield* projections.getThreadProjection(parentThreadId);
      for (const entry of cases) {
        const task = subagents.find((subagent) => subagent.prompt === `Task ${entry.name}`)!;
        const child = yield* projections.getThreadProjection(task.childThreadId!);
        // Stored with the child's creation, so its first turn pins it before any request.
        assert.deepEqual(child.thread.accountChoice ?? null, entry.expected, entry.name);
        assert.isNull(child.thread.accountMovedAt ?? null, entry.name);
        assert.isUndefined(child.thread.accountMovedAtByProviderThread, entry.name);
      }
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each(["user", "self", "queued", "stopped"])("relays questions (%s)", (source) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const reactor = yield* DelegatedTaskQuestionReactor.DelegatedTaskQuestionReactor;
      const parentThreadId = ThreadId.make("thread:question-parent");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-question-parent"),
        threadId: parentThreadId,
        projectId: ProjectId.make("project:question"),
        title: "Parent",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("start-question-parent"),
        threadId: parentThreadId,
        messageId: MessageId.make("message:question-parent"),
        text: "Delegate the research",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const parentRun = (yield* projections.getThreadProjection(parentThreadId)).runs[0]!;
      yield* orchestrator.dispatch({
        type: "delegated_task.request",
        commandId: CommandId.make("delegate-question-task"),
        parentThreadId,
        parentRunId: parentRun.id,
        parentNodeId: parentRun.rootNodeId!,
        task: "Research the sources",
        completionWake: "settled_only",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy: "agent",
        creationSource: "mcp",
      });
      const task = (yield* projections.getThreadProjection(parentThreadId)).subagents[0]!;
      const childRun = (yield* projections.getThreadRecords(task.childThreadId!, ["runs"]))
        .runs[0]!;
      const now = yield* DateTime.now;
      const requestEvent = (
        eventId: string,
        requestId: string,
        responseCapability: "live" | "message" = "message",
        kind: "user_input" | "command" = "user_input",
        run = childRun,
      ) =>
        ({
          id: EventId.make(eventId),
          type: "runtime-request.updated",
          threadId: task.childThreadId!,
          runId: run.id,
          occurredAt: now,
          payload: {
            id: RuntimeRequestId.make(requestId),
            nodeId: run.rootNodeId!,
            providerTurnId: null,
            nativeRequestRef: null,
            kind,
            status: "pending",
            responseCapability:
              responseCapability === "live"
                ? { type: "live", providerSessionId: ProviderSessionId.make("session:question") }
                : { type: "message" },
            createdAt: now,
            resolvedAt: null,
          },
        }) satisfies OrchestrationV2DomainEvent;
      const question = requestEvent("event:question", "request:question", "live");
      const asyncQuestion = requestEvent("event:async-question", "request:async-question");
      const answered = requestEvent("event:answered", "request:answered", "live");
      const approval = requestEvent("event:approval", "request:approval", "message", "command");
      const eventSink = yield* EventSink.EventSinkV2;
      yield* eventSink.write({
        events: [question, asyncQuestion, answered, approval],
      });

      yield* reactor.handle(question);
      assert.isFalse(
        (yield* projections.getThreadProjection(parentThreadId)).messages.some(
          (message) => message.notification !== undefined,
        ),
      );
      yield* reactor.handle(asyncQuestion);
      assert.equal(
        (yield* projections.getThreadProjection(parentThreadId)).messages.filter(
          (message) => message.notification !== undefined,
        ).length,
        1,
      );
      yield* reactor.handle(asyncQuestion);
      yield* reactor.handle(answered);
      yield* eventSink.write({
        events: [
          {
            ...answered,
            id: EventId.make("event:answered-resolved"),
            payload: { ...answered.payload, status: "resolved", resolvedAt: now },
          },
        ],
      });
      yield* reactor.handle(answered);
      yield* reactor.handle(approval);

      const wakes = (yield* projections.getThreadProjection(parentThreadId)).messages.filter(
        (message) => message.notification !== undefined,
      );
      assert.include(wakes[0]?.text, "asked a question and is still working");
      assert.deepEqual(
        wakes.map((message) => message.notification),
        [
          {
            source: {
              kind: "delegated_task",
              taskIds: [task.id],
              childThreadId: task.childThreadId!,
            },
            outcome: "updated",
            summary: 'Delegated task "Research the sources" has a question',
          },
        ],
      );

      const wakeRun = (yield* projections.getThreadRecords(parentThreadId, ["runs"])).runs.find(
        (run) => run.userMessageId === wakes[0]!.id,
      )!;
      assert.equal(wakeRun.status, "queued");
      const resolved = {
        ...asyncQuestion,
        id: EventId.make("event:question-resolved"),
        payload: { ...asyncQuestion.payload, status: "resolved" as const, resolvedAt: now },
      };
      yield* eventSink.write({ events: [resolved] });
      yield* reactor.handle(resolved);
      assert.equal(
        (yield* projections.getThreadRecords(parentThreadId, ["runs"])).runs.find(
          (run) => run.id === wakeRun.id,
        )?.status,
        "cancelled",
      );
      const parentCompleted = {
        id: EventId.make("event:question-parent-completed"),
        type: "run.updated",
        threadId: parentThreadId,
        runId: parentRun.id,
        occurredAt: now,
        payload: { ...parentRun, status: "completed", completedAt: now },
      } satisfies OrchestrationV2DomainEvent;
      for (const status of [
        "preparing",
        "starting",
        "running",
        "queued",
        "cancelled",
        "rolled_back",
        "interrupted",
      ] as const) {
        yield* reactor.handle({ ...parentCompleted, payload: { ...parentRun, status } });
      }
      assert.equal(
        (yield* projections.getThreadRecords(parentThreadId, ["messages"])).messages.length,
        2,
      );
      yield* eventSink.write({ events: [parentCompleted] });
      for (const state of ["disposed", "pending"] as const) {
        yield* eventSink.write({
          events: [
            {
              id: EventId.make(`event:question-task-${state}`),
              type: "subagent.updated",
              threadId: parentThreadId,
              occurredAt: now,
              payload: { ...task, completionDelivery: { state, observedByRunId: null } },
            },
          ],
        });
        yield* reactor.handle(parentCompleted);
        if (state === "disposed") {
          yield* reactor.handle(question);
          assert.equal(
            (yield* projections.getThreadRecords(parentThreadId, ["messages"])).messages.length,
            2,
          );
        }
      }
      yield* reactor.handle(parentCompleted);
      const caughtUp = (yield* projections.getThreadProjection(parentThreadId)).messages.filter(
        (message) => message.notification !== undefined,
      );
      assert.equal(caughtUp.length, 2);
      assert.equal(
        caughtUp.filter((message) => message.text.includes(`requestId ${question.payload.id}.`))
          .length,
        1,
      );
      assert.include(caughtUp[1]?.text, "is blocked on a question");
      assert.isFalse(
        caughtUp.some((message) => message.text.includes(`requestId ${answered.payload.id}.`)),
      );
      yield* reactor.handle(question);
      assert.equal(
        (yield* projections.getThreadProjection(parentThreadId)).messages.filter(
          (message) => message.notification !== undefined,
        ).length,
        2,
      );
      const terminalQuestion = requestEvent(
        "event:terminal-question",
        "request:terminal-question",
        "live",
      );
      yield* eventSink.write({ events: [terminalQuestion] });
      yield* reactor.handle(terminalQuestion);
      assert.equal(
        (yield* projections.getThreadProjection(parentThreadId)).messages.filter(
          (message) => message.notification !== undefined,
        ).length,
        3,
      );
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("event:question-parent-running-again"),
            type: "run.updated",
            threadId: parentThreadId,
            runId: parentRun.id,
            occurredAt: now,
            payload: { ...parentRun, status: "running", completedAt: null },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "delegated_task.wake-policy",
        commandId: CommandId.make("terminal-question-wait-ended"),
        parentThreadId,
        taskId: task.id,
        completionWake: "always",
      });
      const upgradedQuestion = requestEvent(
        "event:upgraded-question",
        "request:upgraded-question",
        "live",
      );
      yield* eventSink.write({ events: [upgradedQuestion] });
      yield* reactor.handle(upgradedQuestion);
      assert.equal(
        (yield* projections.getThreadProjection(parentThreadId)).messages.filter(
          (message) => message.notification !== undefined,
        ).length,
        4,
      );
      const waitDelivered = requestEvent("event:wait-delivered", "request:wait-delivered", "live");
      const waitDeliveredParentCompleted = {
        ...parentCompleted,
        id: EventId.make("event:wait-delivered-parent-completed"),
      };
      yield* eventSink.write({ events: [waitDelivered, waitDeliveredParentCompleted] });
      yield* reactor.handle(waitDeliveredParentCompleted);
      assert.isFalse(
        (yield* projections.getThreadProjection(parentThreadId)).messages.some((message) =>
          message.text.includes(`requestId ${waitDelivered.payload.id}.`),
        ),
      );
      if (source === "queued" || source === "stopped") {
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("event:question-child-running"),
              type: "run.updated",
              threadId: task.childThreadId!,
              occurredAt: now,
              payload: { ...childRun, status: "running", startedAt: now },
            },
          ],
        });
      } else
        yield* eventSink.write({
          commandId: CommandId.make("command:runtime-reconcile:question-followup"),
          events: [
            {
              id: EventId.make("event:question-child-completed"),
              type: "run.updated",
              threadId: task.childThreadId!,
              occurredAt: now,
              payload: { ...childRun, status: "completed", completedAt: now },
            },
            {
              id: EventId.make("event:question-task-completed"),
              type: "subagent.updated",
              threadId: parentThreadId,
              occurredAt: now,
              payload: {
                ...task,
                status: "completed",
                result: "Sources researched.",
                completedAt: now,
              },
            },
          ],
        });
      if (source === "stopped") {
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop-before-self-followup"),
          threadId: parentThreadId,
        });
      }
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("question-followup"),
        threadId: task.childThreadId!,
        messageId: MessageId.make("message:question-followup"),
        text: "Check the sources again",
        attachments: [],
        dispatchMode: {
          type:
            source === "queued" || source === "stopped"
              ? "queue_after_active"
              : "start_immediately",
        },
        createdBy: source === "user" ? "user" : "agent",
        creationSource: source === "user" ? "web" : "mcp",
        ...(source === "user" ? {} : { senderThreadId: task.childThreadId! }),
      });
      const followup = (yield* projections.getThreadRecords(task.childThreadId!, [
        "runs",
      ])).runs.find((run) => run.userMessageId === "message:question-followup")!;
      if (source === "stopped") {
        assert.isUndefined(followup.delegatedTaskId);
        const lateQuestion = requestEvent(
          "event:late-question",
          "request:late-question",
          "live",
          "user_input",
          followup,
        );
        yield* eventSink.write({ events: [lateQuestion] });
        yield* reactor.handle(lateQuestion);
        const stopped = yield* projections.getThreadRecords(parentThreadId, [
          "subagents",
          "messages",
        ]);
        assert.equal(stopped.subagents.length, 1);
        assert.isFalse(
          stopped.messages.some((message) =>
            message.text.includes(`requestId ${lateQuestion.payload.id}`),
          ),
        );
        return;
      }
      assert.isDefined(followup.delegatedTaskId);
      assert.notEqual(followup.delegatedTaskId, task.id);
      if (source === "queued") {
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("event:question-original-finished"),
              type: "run.updated",
              threadId: task.childThreadId!,
              occurredAt: now,
              payload: { ...childRun, status: "completed", completedAt: now },
            },
            {
              id: EventId.make("event:question-followup-started"),
              type: "run.updated",
              threadId: task.childThreadId!,
              occurredAt: now,
              payload: { ...followup, status: "running", startedAt: now },
            },
          ],
        });
      }
      const followupQuestion = requestEvent(
        "event:followup-question",
        "request:followup-question",
        "live",
        "user_input",
        followup,
      );
      yield* eventSink.write({ events: [followupQuestion] });
      yield* reactor.handle(followupQuestion);
      const followupWake = (yield* projections.getThreadRecords(parentThreadId, [
        "messages",
      ])).messages.find((message) =>
        message.text.includes(`requestId ${followupQuestion.payload.id}`),
      )!;
      assert.deepEqual(followupWake.notification?.source, {
        kind: "delegated_task",
        taskIds: [followup.delegatedTaskId],
        childThreadId: task.childThreadId!,
      });
      if (source === "queued") {
        for (const [run, text] of [
          [childRun, "Original result"],
          [followup, "Continuation result"],
        ] as const) {
          yield* eventSink.write({
            events: [
              {
                id: EventId.make(`event:result:${run.id}`),
                type: "message.updated",
                threadId: task.childThreadId!,
                runId: run.id,
                occurredAt: now,
                payload: {
                  id: MessageId.make(`message:result:${run.id}`),
                  threadId: task.childThreadId!,
                  runId: run.id,
                  nodeId: run.rootNodeId,
                  role: "assistant",
                  text,
                  attachments: [],
                  streaming: false,
                  createdBy: "agent",
                  creationSource: "provider",
                  createdAt: now,
                  updatedAt: now,
                },
              },
              {
                id: EventId.make(`event:finished:${run.id}`),
                type: "run.updated",
                threadId: task.childThreadId!,
                occurredAt: now,
                payload: { ...run, status: "completed", startedAt: now, completedAt: now },
              },
            ],
          });
        }
        yield* orchestrator.recoverDelegatedTasks;
        const finished = yield* projections.getThreadRecords(parentThreadId, ["subagents"]);
        for (const [id, result] of [
          [task.id, "Original result"],
          [followup.delegatedTaskId, "Continuation result"],
        ] as const) {
          const settled = finished.subagents.find((candidate) => candidate.id === id)!;
          assert.equal(settled.status, "completed");
          assert.equal(settled.result, result);
        }
      }
    }).pipe(Effect.provide(DelegatedTaskQuestionReactor.layer.pipe(Layer.provideMerge(layerTest)))),
  );
}
