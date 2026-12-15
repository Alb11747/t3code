import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  MessageId,
  type ModelSelection,
  NodeId,
  PlanId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Tracer from "effect/Tracer";
import * as SqlClient from "effect/sql/SqlClient";
import * as ProjectionStore from "./ProjectionStore.ts";
import { verifyKeepWarmShell } from "./ProjectionStore.keepWarm.fork.testkit.ts";
import { layerReaderDatabase } from "../persistence/testkit/SqliteRouting.ts";
import { resolveThreadAddresses } from "../mcp/mcpAddresses.fork.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

export function runProjectionStoreForkSuite<E>({
  addRolledBackRecoveryCandidate,
  layerTest,
  driver,
  providerInstanceId,
  modelSelection,
  traceSqlStatements,
}: {
  addRolledBackRecoveryCandidate: (
    suffix: string,
  ) => Effect.Effect<
    ThreadId,
    ProjectionStore.ProjectionStoreV2Error,
    ProjectionStore.ProjectionStoreV2
  >;
  layerTest: Layer.Layer<ProjectionStore.ProjectionStoreV2 | SqlClient.SqlClient, E>;
  driver: ProviderDriverKind;
  providerInstanceId: ProviderInstanceId;
  modelSelection: ModelSelection;
  traceSqlStatements: () => { tracer: Tracer.Tracer; statements: string[] };
}) {
  it.effect.each([false, true])(
    "shells show only the active run's hold (compaction: %s)",
    (compact) =>
      Effect.gen(function* () {
        yield* verifyKeepWarmShell(yield* addRolledBackRecoveryCandidate("keep-warm"), compact);
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect("finds threads by their provider threads' native session ids", () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = yield* addRolledBackRecoveryCandidate("native-ids");
      const now = yield* DateTime.now;
      yield* store.apply({
        id: EventId.make("event:native-ids:provider-thread"),
        type: "provider-thread.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: ProviderThreadId.make("provider-thread:native-ids"),
          appThreadId: threadId,
          driver,
          providerInstanceId,
          providerSessionId: null,
          ownerNodeId: null,
          nativeThreadRef: { driver, nativeId: "native-session", strength: "strong" },
          nativeConversationHeadRef: null,
          lastRunOrdinal: null,
          handoffIds: [],
          forkedFrom: null,
          status: "active",
          firstRunOrdinal: 1,
          createdAt: now,
          updatedAt: now,
        },
      });
      const [found] = yield* store.getThreadsByNativeIds(["native-session", "unknown-session"]);
      assert.deepEqual(found && { nativeId: found.nativeId, id: found.id }, {
        nativeId: "native-session",
        id: threadId,
      });
    }).pipe(
      Effect.provide(
        ProjectionStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provideMerge(layerReaderDatabase),
        ),
      ),
    ),
  );

  it.effect(
    "idle compaction sees only still-asking machine links and actionable proposed plans",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = yield* addRolledBackRecoveryCandidate("idle-compaction-signals");
        const now = yield* DateTime.now;
        const later = DateTime.add(now, { seconds: 1 });
        const nodeId = NodeId.make("node:idle-compaction-signals");
        const link = {
          id: TurnItemId.make("idle-compaction-link"),
          threadId,
          runId: null,
          nodeId,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 2,
          status: "waiting",
          type: "link_request",
          linkStatus: "pending",
          title: null,
          reason: "Continue on the other machine",
          startedAt: now,
          completedAt: null,
          updatedAt: later,
        } as const;
        yield* store.apply({
          id: EventId.make("idle-compaction-link"),
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: link,
        });
        const isWaiting = store.hasIdleCompactionWait(threadId);
        assert.isTrue(yield* isWaiting);
        for (const createdBy of ["agent", "user"] as const) {
          yield* store.apply({
            id: EventId.make(`idle-compaction-reply-${createdBy}`),
            type: "message.updated",
            threadId,
            occurredAt: later,
            payload: {
              id: MessageId.make(`idle-compaction-reply-${createdBy}`),
              threadId,
              runId: null,
              nodeId: null,
              role: "user",
              text: "Continue",
              createdBy,
              creationSource: createdBy === "agent" ? "server" : "web",
              attachments: [],
              streaming: false,
              createdAt: later,
              updatedAt: later,
            },
          });
          assert.equal(yield* isWaiting, createdBy === "agent");
        }
        for (const [kind, status, waits] of [
          ["todo_list", "active", false],
          ["proposed_plan", "draft", false],
          ["proposed_plan", "active", true],
          ["proposed_plan", "completed", false],
          ["proposed_plan", "superseded", false],
        ] as const) {
          yield* store.apply({
            id: EventId.make(`idle-compaction-plan-${kind}-${status}`),
            type: "plan.updated",
            threadId,
            occurredAt: later,
            payload: {
              id: PlanId.make(`idle-compaction-plan-${kind}`),
              threadId,
              runId: null,
              nodeId,
              status,
              ...(kind === "proposed_plan" ? { kind, markdown: "A plan" } : { kind, steps: [] }),
            },
          });
          assert.equal(yield* isWaiting, waits);
        }
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect("applies both inbox filters to status-scoped queue reads", () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = yield* addRolledBackRecoveryCandidate("inbox-queue-filters");
      const {
        runs: [previous],
      } = yield* store.getThreadProjection(threadId);
      const now = yield* DateTime.now;
      const queued = {
        ...previous!,
        status: "queued" as const,
        startedAt: null,
        completedAt: null,
      };
      const work = { ...queued, id: RunId.make("run:inbox-queue:work"), ordinal: 2 };
      const inbox = {
        ...queued,
        id: RunId.make("run:inbox-queue:pending"),
        ordinal: 3,
        inboxOnly: true as const,
      };
      const uncertain = {
        ...inbox,
        id: RunId.make("run:inbox-queue:uncertain"),
        ordinal: 4,
        deliveryUncertain: true as const,
      };
      for (const run of [work, inbox, uncertain]) {
        yield* store.apply({
          id: EventId.make(run.id),
          type: "run.updated",
          threadId,
          occurredAt: now,
          payload: run,
        });
      }
      const read = (inboxRuns: "hide" | "pending") =>
        store.getThreadRecords(threadId, ["runs"], { runStatuses: ["queued"], inboxRuns });
      assert.deepEqual(
        (yield* read("hide")).runs.map(({ id }) => id),
        [work.id, uncertain.id],
      );
      assert.deepEqual(
        (yield* read("pending")).runs.map(({ id }) => id),
        [inbox.id],
      );
    }).pipe(Effect.provide(layerTest)),
  );

  const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
  const threadPathCandidatesUseTheWorktreeKeyIndex = Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    const create = (
      id: string,
      input: {
        readonly projectId: string;
        readonly worktreePath: string | null;
        readonly archived?: boolean;
        readonly settled?: boolean;
      },
    ) => {
      const threadId = ThreadId.make(id);
      const thread = {
        createdBy: "user" as const,
        creationSource: "web" as const,
        id: threadId,
        projectId: ProjectId.make(input.projectId),
        title: `Title for ${id}`,
        providerInstanceId,
        modelSelection,
        runtimeMode: "full-access" as const,
        interactionMode: "default" as const,
        branch: input.worktreePath === null ? null : id,
        worktreePath: input.worktreePath,
        activeProviderThreadId: null,
        lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
        archivedAt: input.archived === true ? now : null,
        settledOverride: input.settled === true ? ("settled" as const) : null,
        settledAt: input.settled === true ? now : null,
        lastVisitedAt: null,
        deletedAt: null,
      };
      return store
        .apply({
          id: EventId.make(`event:${id}:created`),
          type: "thread.created",
          threadId,
          occurredAt: now,
          payload: thread,
        })
        .pipe(Effect.as(thread));
    };
    const nowIso = DateTime.formatIso(now);
    const tracked = encodeJson([{ path: "D:/Shared/lib", name: "lib" }]);
    yield* sql`
    INSERT INTO projection_projects
      (project_id, title, workspace_root, scripts_json, created_at, updated_at, tracked_folders_json)
    VALUES
      ('project:repo', 'Repo', ${"C:\\Repos\\app"}, '[]', ${nowIso}, ${nowIso}, ${tracked}),
      ('project:idle', 'Idle', 'E:/Idle', '[]', ${nowIso}, ${nowIso}, '[]')
  `;
    // A two-repository task folder: the thread works in app/, its sibling lib/ sits beside it.
    const repositories = encodeJson([
      { repositoryPath: "D:/Shared/lib", worktreePath: "C:/Work/T3/task-1/lib", name: "lib" },
    ]);
    yield* sql`
    INSERT INTO task_folders
      (root, real_root, project_id, project_root, anchor, project_path, project_is_worktree,
       repositories_json, created_at)
    VALUES ('C:/Work/T3/task-1', 'C:/Work/T3/task-1', 'project:repo', ${"C:\\Repos\\app"},
      'C:/Repos', 'C:/Work/T3/task-1/app', 1, ${repositories}, ${nowIso})
  `;
    yield* create("thread:wt", { projectId: "project:repo", worktreePath: "C:\\Work\\T3\\wt-1" });
    yield* create("thread:wt-archived", {
      projectId: "project:repo",
      worktreePath: "c:/work/t3/wt-1/",
      archived: true,
      settled: true,
    });
    yield* create("thread:sibling", {
      projectId: "project:repo",
      worktreePath: "C:\\Work\\T3\\wt-10",
    });
    yield* create("thread:task", {
      projectId: "project:repo",
      worktreePath: "C:/Work/T3/task-1/app",
    });
    yield* create("thread:root", { projectId: "project:repo", worktreePath: null });
    const deleted = yield* create("thread:deleted", {
      projectId: "project:repo",
      worktreePath: "C:\\Work\\T3\\wt-1\\nested",
    });
    yield* store.apply({
      id: EventId.make("event:thread:deleted:deleted"),
      type: "thread.deleted",
      threadId: deleted.id,
      occurredAt: now,
      payload: { ...deleted, deletedAt: now },
    });

    const candidates = (key: string, ancestorKeys: ReadonlyArray<string>) =>
      store.listThreadPathCandidates({ key, ancestorKeys }).pipe(
        Effect.map(({ threads, projects }) => ({
          // One candidate per matching folder (a task folder's root and real root, say); the
          // service keeps each thread's closest.
          threads: [
            ...new Map(
              threads.map((row) => {
                const entry = [
                  String(row.threadId),
                  row.field,
                  row.archived,
                  row.deleted,
                  row.settled,
                ];
                return [encodeJson(entry), entry] as const;
              }),
            ).values(),
          ].toSorted((left, right) => String(left[0]).localeCompare(String(right[0]))),
          projects: projects.map((row) => [row.projectId, row.field, row.path]),
        })),
      );
    // The loose key range keeps wt-10 out of wt-1 and finds archived and deleted threads.
    assert.deepEqual(yield* candidates("c:/work/t3/wt-1", ["c:", "c:/work", "c:/work/t3"]), {
      threads: [
        ["thread:deleted", "worktreePath", false, true, false],
        ["thread:wt", "worktreePath", false, false, false],
        ["thread:wt-archived", "worktreePath", true, false, true],
      ],
      projects: [],
    });
    // A path inside the project root finds the project and the thread working at its root.
    assert.deepEqual(yield* candidates("c:/repos/app/src", ["c:", "c:/repos", "c:/repos/app"]), {
      threads: [["thread:root", "projectRoot", false, false, false]],
      projects: [["project:repo", "projectRoot", "C:\\Repos\\app"]],
    });
    // A tracked folder outside the root belongs to the project and its root-mode threads.
    assert.deepEqual(yield* candidates("d:/shared/lib", ["d:", "d:/shared"]), {
      threads: [["thread:root", "trackedFolder", false, false, false]],
      projects: [["project:repo", "trackedFolder", "D:/Shared/lib"]],
    });
    // A sibling repository's worktree belongs to the thread working in the task folder.
    assert.deepEqual(
      yield* candidates("c:/work/t3/task-1/lib", [
        "c:",
        "c:/work",
        "c:/work/t3",
        "c:/work/t3/task-1",
      ]),
      { threads: [["thread:task", "taskFolder", false, false, false]], projects: [] },
    );
    // A project with no threads still claims its folder.
    assert.deepEqual(yield* candidates("e:/idle", ["e:"]), {
      threads: [],
      projects: [["project:idle", "projectRoot", "E:/Idle"]],
    });

    const { tracer, statements } = traceSqlStatements();
    yield* store
      .listThreadPathCandidates({ key: "c:/work", ancestorKeys: ["c:"] })
      .pipe(Effect.withTracer(tracer));
    const query = statements.find((statement) => statement.includes("AS worktree_path"));
    assert.isDefined(query);
    const plan = (yield* sql.unsafe<{ readonly detail: string }>(`EXPLAIN QUERY PLAN ${query}`))
      .map((row) => row.detail)
      .join("\n");
    // Worktree matches read the key index instead of scanning threads.
    assert.include(plan, "worktree_path_key_idx");
    assert.notMatch(plan, /SCAN t\b/);
  });
  it.layer(layerTest)("ProjectionStoreV2", (it) => {
    it.effect(
      "path candidates come from the worktree key index and include archived and deleted threads",
      () => threadPathCandidatesUseTheWorktreeKeyIndex,
    );

    it.effect.each(["explicitQueue", "nowDelivery"] as const)(
      "keeps a run's %s marker through a run.updated that omits it",
      (marker) =>
        Effect.gen(function* () {
          const store = yield* ProjectionStore.ProjectionStoreV2;
          const threadId = yield* addRolledBackRecoveryCandidate(
            `delivery-marker-stale-update:${marker}`,
          );
          const projection = yield* store.getThreadProjection(threadId);
          const run = projection.runs[0]!;
          const now = yield* DateTime.now;
          const update = (id: string, payload: typeof run) =>
            ({
              id: EventId.make(`event:delivery-marker-stale-update:${marker}:${id}`),
              type: "run.updated",
              threadId,
              runId: run.id,
              providerInstanceId,
              occurredAt: now,
              payload,
            }) as const;
          const marked = update("marked", { ...run, [marker]: true });
          const completed = update("completed", { ...run, status: "completed", completedAt: now });
          const reduced = ProjectionStore.applyToProjection(
            ProjectionStore.applyToProjection(projection, marked),
            completed,
          );
          assert.equal(reduced.runs[0]?.[marker], true);
          yield* store.apply(marked);
          yield* store.apply(completed);
          const updated = (yield* store.getThreadProjection(threadId)).runs[0];
          assert.equal(updated?.status, "completed");
          assert.equal(updated?.[marker], true);
        }),
    );

    it.effect("lists a thread whose latest turn failed to reach its provider", () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = yield* addRolledBackRecoveryCandidate("outage");
        const original = (yield* store.getThreadProjection(threadId)).runs[0]!;
        const now = yield* DateTime.now;
        const listed = Effect.map(store.getOutageRecoveryCandidates(now), (rows) =>
          rows.find((row) => row.id === threadId),
        );
        yield* store.apply({
          id: EventId.make("event:outage:error"),
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make("outage:error"),
            threadId,
            runId: original.id,
            nodeId: original.rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 2,
            status: "failed",
            title: "Provider error",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "error",
            failure: {
              class: "transport_error",
              message: "Could not reach the Claude API (connection error, no HTTP response).",
              code: "unknown",
              retryable: true,
            },
          },
        });
        assert.isUndefined(yield* listed);
        yield* store.apply({
          id: EventId.make("event:outage:run-failed"),
          type: "run.updated",
          threadId,
          occurredAt: now,
          payload: { ...original, status: "failed", completedAt: now },
        });
        assert.deepEqual(yield* listed, {
          id: threadId,
          latestRunId: original.id,
          failedAt: now,
          failedRunMessageId: original.userMessageId,
        });
        // A failure before the window is left to a person.
        assert.isUndefined(
          (yield* store.getOutageRecoveryCandidates(DateTime.add(now, { seconds: 1 }))).find(
            (row) => row.id === threadId,
          ),
        );
        // A settled thread is done, so its failure waits for a person.
        yield* store.apply({
          id: EventId.make("event:outage:settled"),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: now,
          payload: { ...(yield* store.getThread(threadId)), settledAt: now },
        });
        assert.isUndefined(yield* listed);
      }),
    );
  });

  it.effect(
    "MCP address lookup preserves exact deleted IDs and finds prefix and native candidates",
    () =>
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const providerInstanceId = ProviderInstanceId.make("codex");
        const create = (threadId: ThreadId, deleted = false) =>
          Effect.gen(function* () {
            const payload = {
              createdBy: "user" as const,
              creationSource: "web" as const,
              id: threadId,
              projectId: ProjectId.make("project:a"),
              title: threadId,
              providerInstanceId,
              modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
              runtimeMode: "full-access" as const,
              interactionMode: "default" as const,
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              snoozedUntil: null,
              lastVisitedAt: null,
              deletedAt: null,
            };
            yield* store.apply({
              id: EventId.make(`event:short:${threadId}`),
              type: "thread.created",
              threadId,
              occurredAt: now,
              payload,
            });
            if (deleted)
              yield* store.apply({
                id: EventId.make(`event:short-deleted:${threadId}`),
                type: "thread.deleted",
                threadId,
                occurredAt: now,
                payload: { ...payload, deletedAt: now },
              });
          });
        const delegated = ThreadId.make(
          "thread:delegated-task:command%3Amcp%3Ab362d26a-62cf-4fd7-992d-37d7b53b6132%3Adelegate-task%3A60114142-4ad8-4dea-90ab-bd290cf71bee",
        );
        const deletedWeb = ThreadId.make("60114142-4ad8-4dea-90ab-bd290cf71bee");
        const launch = ThreadId.make("mcp:launch:60114142ffff");
        const midSegment = ThreadId.make("mcp:a60114142");
        yield* create(delegated);
        yield* create(deletedWeb, true);
        yield* create(launch);
        yield* create(midSegment);

        assert.sameDeepMembers(
          [...(yield* store.findThreadIdsContaining("60114142"))],
          [
            { threadId: delegated, deleted: false },
            { threadId: deletedWeb, deleted: true },
            { threadId: launch, deleted: false },
          ],
        );
        assert.deepEqual(
          [...(yield* store.findThreadIdsContaining("b362d26a"))],
          [{ threadId: delegated, deleted: false }],
        );
        assert.deepEqual([...(yield* store.findThreadIdsContaining("%"))], []);

        const nativeId = deletedWeb;
        yield* store.apply({
          id: EventId.make("event:short:native-owner"),
          type: "provider-thread.updated",
          threadId: midSegment,
          occurredAt: now,
          payload: {
            id: ProviderThreadId.make("provider-thread:uuid-owner"),
            appThreadId: midSegment,
            driver,
            providerInstanceId,
            providerSessionId: null,
            ownerNodeId: null,
            nativeThreadRef: {
              driver,
              nativeId: nativeId.toUpperCase(),
              strength: "strong",
            },
            nativeConversationHeadRef: null,
            firstRunOrdinal: 1,
            lastRunOrdinal: null,
            handoffIds: [],
            forkedFrom: null,
            status: "active",
            createdAt: now,
            updatedAt: now,
          },
        });
        assert.sameDeepMembers(
          [
            ...(yield* store.findThreadIdsContaining(nativeId, {
              threadId: midSegment,
              providerInstanceId,
            })),
          ],
          [
            { threadId: delegated, deleted: false },
            { threadId: deletedWeb, deleted: true },
            { threadId: midSegment, deleted: false, nativeMatch: true },
          ],
        );

        const tombstone = ThreadId.make("thread:delegated-task:command%3Amcp%3Aexample%253Akey");
        const liveAlternate = ThreadId.make("thread:delegated-task:command%3Amcp%3Aexample%3Akey");
        yield* create(tombstone, true);
        yield* create(liveAlternate);
        assert.isNull(yield* store.getThreadShell(tombstone));
        // A thread-delegate child's id nests its owner's id encoded twice; its task UUID ends it.
        const nested = ThreadId.make(
          "thread:delegated-task:command%3Amcp%3Athread-delegate%253Amcp%253Alaunch%253Aabc123%3Athread-delegate%3A7285057e-5bb2-47cb-8445-0bc409f0d51e",
        );
        yield* create(nested);
        const resolved = yield* Effect.forEach(
          [
            `t3-thread://v1/${tombstone}`,
            tombstone.slice("thread:".length),
            "7285057e-5bb2-47cb-8445-0bc409f0d51e",
            "7285057E-5bb2",
          ],
          (threadId) => resolveThreadAddresses({ threadId }),
        ).pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, {
            environmentId: EnvironmentId.make("env-test"),
            requestNamespace: "test",
            thread: undefined,
            client: undefined,
            capabilities: new Set<McpInvocationContext.McpCapability>(["orchestration"]),
            issuedAt: 0,
          }),
          Effect.provide(
            Layer.mock(ThreadManagement.ThreadManagementService)({
              findThreadIdentity: (id) => store.findThread(id).pipe(Effect.orDie),
              getThreadShell: (id) => store.getThreadShell(id).pipe(Effect.orDie),
              findThreadIdsContaining: (hex, nativeOwner) =>
                store.findThreadIdsContaining(hex, nativeOwner).pipe(Effect.orDie),
            }),
          ),
        );
        assert.deepEqual(
          resolved.map((params) => params.threadId),
          [tombstone, tombstone, nested, nested],
        );
      }).pipe(Effect.provide(layerTest)),
  );
}
