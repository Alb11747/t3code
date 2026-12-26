import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  PlanId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { projectThreadAwarenessV2 } from "@t3tools/shared/agentAwareness";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Tracer from "effect/Tracer";
import * as SqlClient from "effect/sql/SqlClient";
import { modelSwitchSince } from "./modelSwitch.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { verifyKeepWarmShell } from "./ProjectionStore.keepWarm.fork.testkit.ts";
import { layerReaderDatabase } from "../persistence/testkit/SqliteRouting.ts";
import { resolveThreadAddresses } from "../mcp/mcpAddresses.fork.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { codexThreadFunding } from "../usage/codexThreadFunding.fork.ts";
import {
  makeProviderThread,
  makeTurnItem,
  providerThreadUpdatedEvent,
  runEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";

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
    "shells show only the active run's or a native subagent's hold (compaction: %s)",
    (compact) =>
      Effect.gen(function* () {
        yield* verifyKeepWarmShell(yield* addRolledBackRecoveryCandidate("keep-warm"), compact);
      }).pipe(Effect.provide(layerTest)),
  );

  // rules.md#codex-credit-limits. The recovery query cannot call `codexThreadFunding`.
  it.effect("finds a limit without a reset exactly where the thread's saved funding waits", () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = yield* addRolledBackRecoveryCandidate("funding-wait");
      const { runs, thread } = yield* store.getThreadRecords(threadId, ["runs"]);
      const run = runs[0]!;
      const now = yield* DateTime.now;
      const providerThreadId = ProviderThreadId.make("provider-thread:funding-wait");
      yield* store.apply(
        providerThreadUpdatedEvent(
          "event:funding-wait:provider-thread",
          makeProviderThread(threadId, providerThreadId, now),
        ),
      );
      yield* store.apply(
        turnItemUpdatedEvent(
          "event:funding-wait:error",
          makeTurnItem(threadId, TurnItemId.make("funding-wait:error"), now, {
            type: "error",
            runId: run.id,
            nodeId: run.rootNodeId,
            ordinal: 2,
            status: "failed",
            title: "Usage limit reached",
            failure: {
              class: "usage_limit",
              message: "Plan limit reached.",
              resetAt: null,
              code: "usageLimitExceeded",
              retryable: null,
            },
          }),
        ),
      );
      yield* store.apply(
        runEvent("event:funding-wait:failed", "run.updated", {
          ...run,
          providerThreadId,
          status: "failed",
        }),
      );
      const found: string[] = [];
      const expected: string[] = [];
      for (const planUsageOnly of [undefined, false, true])
        for (const codexFunding of [undefined, "inherit", "plan-only", "allow-credits"] as const)
          for (const codexQuotaWait of [
            undefined,
            "default",
            "until-reset",
            "return-error",
          ] as const) {
            const saved = { planUsageOnly, codexFunding, codexQuotaWait };
            const name = `${planUsageOnly} ${codexFunding} ${codexQuotaWait}`;
            yield* store.apply({
              id: EventId.make(`event:funding-wait:${name}`),
              type: "thread.metadata-updated",
              threadId,
              occurredAt: now,
              payload: { ...thread, ...saved },
            });
            const candidates = yield* store.getLimitRecoveryCandidates({
              now,
              autoResume: true,
              snooze: false,
            });
            if (candidates.some((candidate) => candidate.id === threadId)) found.push(name);
            if (codexThreadFunding(saved).wait === "until-reset") expected.push(name);
          }
      assert.deepEqual(found, expected);
      assert.include(found, "true undefined undefined");
      // Both shells, which clients read, convert the saved flag the same way.
      yield* store.apply({
        id: EventId.make("event:funding-wait:old-flag"),
        type: "thread.metadata-updated",
        threadId,
        occurredAt: now,
        payload: { ...thread, planUsageOnly: true },
      });
      const shells = [
        ProjectionStore.threadShellFromProjection(yield* store.getThreadProjection(threadId)),
        (yield* store.getShellSnapshot()).threads.find((shell) => shell.id === threadId),
      ];
      for (const shell of shells)
        assert.deepInclude(shell, {
          planUsageOnly: true,
          codexFunding: "plan-only",
          codexQuotaWait: "until-reset",
        });
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("phone notifications read a needs-attention mark as the thread list does", () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = yield* addRolledBackRecoveryCandidate("phone-mark");
      const [run] = (yield* store.getThreadRecords(threadId, ["runs"])).runs;
      if (run === undefined) return yield* Effect.die("Expected a run");
      const startedAt = DateTime.add(run.requestedAt, { minutes: 2 });
      yield* store.apply({
        id: EventId.make("event:phone-mark:run"),
        type: "run.updated",
        threadId,
        occurredAt: startedAt,
        payload: { ...run, status: "completed", startedAt, completedAt: startedAt },
      });
      const phasesWithMarkAt = Effect.fnUntraced(function* (minutes: number) {
        const at = DateTime.add(run.requestedAt, { minutes });
        yield* store.apply({
          id: EventId.make(`event:phone-mark:${minutes}`),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: at,
          payload: {
            ...(yield* store.getThread(threadId)),
            needsAttention: { reason: "Pay the invoice", at: DateTime.formatIso(at) },
          },
        });
        const listed = yield* store.getThreadShell(threadId);
        const [phone] = (yield* store.getAgentAwarenessSnapshot(threadId)).threads;
        return [listed, phone].map((thread) =>
          thread == null
            ? null
            : projectThreadAwarenessV2({
                environmentId: EnvironmentId.make("test"),
                project: { title: "Test" },
                thread,
              })?.phase,
        );
      });
      // Set while the run was queued: it reports its own end.
      assert.deepEqual(yield* phasesWithMarkAt(1), ["completed", "completed"]);
      assert.deepEqual(yield* phasesWithMarkAt(3), ["waiting_for_input", "waiting_for_input"]);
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

  // A command reads a long thread's prompts only back to the run a model switch is measured from.
  it.effect("measures a model switch past a queued message steered into another run", () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = yield* addRolledBackRecoveryCandidate("model-switch-anchor");
      const {
        runs: [previous],
      } = yield* store.getThreadProjection(threadId);
      const created = yield* DateTime.now;
      const at = (second: number) => DateTime.add(created, { seconds: second });
      const selection = (model: string) => ({ ...modelSelection, model });
      // Wakes hide their prompts. Run 3 was queued on "a" and steered into run 4.
      for (const [ordinal, model, status, end] of [
        [2, "b", "completed", 20],
        [3, "a", "cancelled", 45],
        [4, "b", "completed", 50],
        [5, "b", "completed", 60],
      ] as const) {
        yield* store.apply({
          id: EventId.make(`model-switch-anchor-run-${ordinal}`),
          type: "run.updated",
          threadId,
          occurredAt: at(ordinal),
          payload: {
            ...previous!,
            id: RunId.make(`run:model-switch-anchor:${ordinal}`),
            ordinal,
            userMessageId: MessageId.make(`message:model-switch-anchor:${ordinal}`),
            modelSelection: selection(model),
            status,
            startedAt: status === "cancelled" ? null : at(end - 5),
            completedAt: at(end),
          },
        });
      }
      for (const [message, run, inputIntent] of [
        [2, 2, "turn_start"],
        [3, 4, "promoted_queued_to_steer"],
      ] as const) {
        const id = TurnItemId.make(`item:model-switch-anchor:${message}`);
        yield* store.apply({
          id: EventId.make(id),
          type: "turn-item.updated",
          threadId,
          occurredAt: at(message),
          payload: {
            id,
            threadId,
            runId: RunId.make(`run:model-switch-anchor:${run}`),
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: message * 100,
            status: "completed",
            title: null,
            startedAt: at(message),
            completedAt: at(message),
            updatedAt: at(message),
            type: "user_message",
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make(`message:model-switch-anchor:${message}`),
            inputIntent,
            text: "Continue",
            attachments: [],
          },
        });
      }
      const command = yield* store.getThreadRecords(threadId, ["runs", "turnItems"], {
        recentCommandRuns: { keepRunIds: [] },
      });
      const full = yield* store.getThreadProjection(threadId);
      for (const records of [command, full]) {
        assert.deepEqual(modelSwitchSince(records, selection("b")), {});
        assert.deepEqual(modelSwitchSince(records, selection("a")), {
          modelSwitch: { from: selection("b"), to: selection("a") },
        });
      }
    }).pipe(Effect.provide(layerTest)),
  );

  // Older servers stored an idle FYI as an ordinary `turn_start` message.
  it.effect("keeps an unread FYI out of the full timeline index", () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = yield* addRolledBackRecoveryCandidate("inbox-full-index");
      const {
        runs: [previous],
      } = yield* store.getThreadProjection(threadId);
      const now = yield* DateTime.now;
      const itemId = TurnItemId.make("turn-item:inbox-full-index");
      const run = {
        ...previous!,
        id: RunId.make("run:inbox-full-index"),
        ordinal: 2,
        inboxOnly: true as const,
      };
      yield* store.apply({
        id: EventId.make("inbox-full-index-item"),
        type: "turn-item.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: {
          id: itemId,
          threadId,
          runId: run.id,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1_000,
          status: "completed",
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          type: "user_message",
          createdBy: "agent",
          creationSource: "mcp",
          messageId: MessageId.make("message:inbox-full-index"),
          inputIntent: "turn_start",
          text: "FYI",
          attachments: [
            {
              type: "file",
              id: "inbox-full-index-file",
              name: "notes.txt",
              mimeType: "text/plain",
              sizeBytes: 1,
            },
          ],
        },
      });
      for (const [status, startedAt, shown] of [
        ["queued", null, false],
        ["cancelled", null, false],
        ["completed", now, true],
      ] as const) {
        yield* store.apply({
          id: EventId.make(`inbox-full-index-${status}`),
          type: "run.updated",
          threadId,
          occurredAt: now,
          payload: { ...run, status, startedAt, completedAt: status === "queued" ? null : now },
        });
        // Only the full index answers an attachment lookup.
        const { items } = yield* store.getTimelinePage(threadId, {
          attachmentId: "inbox-full-index-file",
          limit: 10,
        });
        assert.equal(
          items.some(({ sourceItemId }) => sourceItemId === itemId),
          shown,
          status,
        );
      }
    }).pipe(Effect.provide(layerTest)),
  );

  // regression: 2026-12-17, direct FYIs folded into a coordinator's prompts were missing from
  // `t3_thread_read`'s default messages view. Thousands of other notices keep the matches sparse.
  it.effect("lists attached agent FYIs, not restored ones, in the messages view", () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      const nowIso = DateTime.formatIso(now);
      const threadId = ThreadId.make("thread:fyi-messages-view");
      const runId = RunId.make("run:fyi-messages-view:1");
      const thread = (
        id: ThreadId,
        forkedFrom: { type: "run"; threadId: ThreadId; runId: RunId } | null,
      ) => ({
        id: EventId.make(`event:${id}:created`),
        type: "thread.created" as const,
        threadId: id,
        occurredAt: now,
        payload: {
          createdBy: "user" as const,
          creationSource: "web" as const,
          id,
          projectId: ProjectId.make("project:fyi-messages-view"),
          title: "FYI messages view",
          providerInstanceId,
          modelSelection,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage:
            forkedFrom === null
              ? { parentThreadId: null, relationshipToParent: null, rootThreadId: id }
              : {
                  parentThreadId: forkedFrom.threadId,
                  relationshipToParent: "fork" as const,
                  rootThreadId: forkedFrom.threadId,
                },
          forkedFrom,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      });
      const created = thread(threadId, null);
      yield* store.apply(created);
      yield* sql`
        INSERT INTO orchestration_v2_projection_runs (
          run_id, thread_id, ordinal, provider, provider_thread_id, status,
          requested_at, completed_at, payload_json
        ) VALUES (${runId}, ${threadId}, 1, 'codex', NULL, 'completed', ${nowIso}, ${nowIso},
          ${encodeJson({
            id: runId,
            threadId,
            ordinal: 1,
            providerInstanceId,
            modelSelection,
            providerThreadId: null,
            userMessageId: "message:fyi-messages-view:lead",
            rootNodeId: null,
            activeAttemptId: null,
            status: "completed",
            requestedAt: nowIso,
            startedAt: nowIso,
            completedAt: nowIso,
            checkpointId: null,
            contextHandoffId: null,
          })})`;
      const items: Array<Record<string, unknown>> = [];
      const add = (type: string, fields: Record<string, unknown>) =>
        items.push({
          id: `turn-item:fyi-messages-view:${items.length}`,
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: items.length + 1,
          status: "completed",
          title: null,
          startedAt: nowIso,
          completedAt: nowIso,
          updatedAt: nowIso,
          type,
          ...fields,
        });
      const fyi = (status: string) =>
        add("notification", {
          status,
          source: { kind: "agent_fyi", threadId: "thread:sender" },
          outcome: "updated",
          summary: "Sender",
          detail: "FYI",
        });
      add("user_message", {
        createdBy: "agent",
        creationSource: "mcp",
        messageId: "message:fyi-messages-view:lead",
        inputIntent: "turn_start",
        text: "Lead",
        attachments: [],
      });
      const attached: Array<string> = [];
      for (let notice = 0; notice < 3_000; notice += 1) {
        if (notice === 1_000 || notice === 2_500) {
          attached.push(String(items.length));
          fyi("completed");
        }
        if (notice === 1_500) fyi("pending");
        add("notification", {
          source:
            notice % 2 === 0
              ? { kind: "system" }
              : { kind: "reporting_thread", childThreadId: "thread:reporter" },
          outcome: "completed",
          summary: "Notice",
        });
      }
      add("assistant_message", {
        messageId: "message:fyi-messages-view:reply",
        text: "Reply",
        streaming: false,
      });
      yield* sql`
        INSERT INTO orchestration_v2_projection_turn_items (
          turn_item_id, thread_id, run_id, node_id, provider_thread_id, provider_turn_id,
          parent_item_id, ordinal, type, status, updated_at, payload_json
        )
        SELECT json_extract(value, '$.id'), ${threadId}, ${runId}, NULL, NULL, NULL, NULL,
          json_extract(value, '$.ordinal'), json_extract(value, '$.type'),
          json_extract(value, '$.status'), ${nowIso}, value
        FROM json_each(${encodeJson(items)})`;
      const ids = (page: ProjectionStore.ProjectionTimelinePage) =>
        page.items.map(({ sourceItemId }) => sourceItemId.split(":").at(-1));
      const expected = ["0", ...attached, String(items.length - 1)];
      const total = items.length;
      const pages: ReadonlyArray<ProjectionStore.ProjectionTimelinePageOptions> = [
        { view: "messages", beforePosition: Number.POSITIVE_INFINITY, limit: 10 },
        { view: "messages", afterPosition: -1, limit: 10 },
        { view: "messages", beforePosition: Number.POSITIVE_INFINITY, limit: 1 },
        { view: "messages", afterPosition: -1, limit: 1 },
        { view: "messages", afterPosition: 5, limit: 1 },
        { view: "messages", beforePosition: total - 2, limit: 1 },
        { view: "messages", afterPosition: 1_200, beforePosition: 2_800, limit: 1 },
      ];
      // A write drops the cached index, so these read a window.
      const windowed = yield* Effect.forEach(pages, (options) =>
        store.apply(created).pipe(Effect.andThen(store.getTimelinePage(threadId, options))),
      );
      assert.deepEqual(ids(windowed[0]!), expected);
      assert.deepEqual(ids(windowed[1]!), expected);
      assert.deepInclude(windowed[2]!, { hasEarlier: true, hasMore: false });
      assert.deepInclude(windowed[3]!, { hasEarlier: false, hasMore: true });
      assert.deepEqual(ids(windowed[4]!), [attached[0]]);
      assert.deepEqual(ids(windowed[5]!), [attached[1]]);
      assert.deepEqual(ids(windowed[6]!), [attached[1]]);
      // An attachment lookup leaves the full index cached; it must answer the same.
      yield* store.getTimelinePage(threadId, { attachmentId: "absent", limit: 1 });
      for (const [index, options] of pages.entries())
        assert.deepEqual(yield* store.getTimelinePage(threadId, options), windowed[index]);

      // A fork reads its inherited rows through the full index.
      const forkId = ThreadId.make("thread:fyi-messages-view:fork");
      yield* store.apply(thread(forkId, { type: "run", threadId, runId }));
      const inherited = yield* store.getTimelinePage(forkId, {
        view: "messages",
        afterPosition: -1,
        limit: 10,
      });
      assert.deepEqual(
        ids(inherited).filter((id) => id !== undefined && /^\d+$/.test(id)),
        expected,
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
