import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  type CompactionLimitsPatch,
  CommandId,
  EventId,
  type OrchestrationV2AppThread,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  resolveCompactionLimits,
  ThreadId,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { moveCompactionLimits } from "./CompactionLimitsMove.fork.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const claude = ProviderDriverKind.make("claudeAgent");
/** In the settings, but its adapter did not load. */
const brokenClaude = ProviderInstanceId.make("claude-broken");
const adapterFor = (id: string) =>
  ({
    instanceId: ProviderInstanceId.make(id),
    driver: ProviderDriverKind.make(id),
    getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
    openSession: () => Effect.die("These tests must not open a provider process"),
  }) as ProviderAdapter.ProviderAdapter["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  ProviderReplayHarness.layerWithRegistry(
    { name: "compaction-limits-move" },
    ProviderAdapterRegistry.layerFromAdapters([adapterFor("codex"), adapterFor("claudeAgent")]),
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
      settings: { providerInstances: { [brokenClaude]: { driver: claude } } },
    },
  ),
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
  layerDatabase,
);

const savedAt = DateTime.makeUnsafe("2026-10-01T12:00:00.000Z");
type OldFields = Partial<OrchestrationV2AppThread>;

/** A thread as an older version saved it. */
const saveThread = Effect.fnUntraced(function* (name: string, driver: string, fields: OldFields) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const sink = yield* EventSink.EventSinkV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threadId = ThreadId.make(`thread:${name}`);
  const instanceId = ProviderInstanceId.make(driver);
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make(`create:${name}`),
    projectId: ProjectId.make("project:compaction-limits-move"),
    threadId,
    title: name,
    modelSelection: { instanceId, model: "test" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  const { compactionLimits: _unset, ...thread } = yield* projections.getThread(threadId);
  yield* sink.write({
    events: [
      {
        id: EventId.make(`event:save:${name}`),
        type: "thread.metadata-updated",
        threadId,
        occurredAt: savedAt,
        payload: { ...thread, updatedAt: savedAt, ...fields },
      },
    ],
  });
  return threadId;
});

const limitsOf = (thread: OrchestrationV2AppThread) =>
  resolveCompactionLimits({
    thread,
    rules: [],
    driver: thread.providerInstanceId === "codex" ? "codex" : claude,
    providerInstanceId: thread.providerInstanceId,
    models: [],
  });

/** Everything a started, woken or compacted thread would add to. */
const readWork = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const [work] = yield* sql`
    SELECT
      (SELECT count(*) FROM orchestration_v2_projection_runs) AS runs,
      (SELECT count(*) FROM orchestration_v2_projection_messages) AS messages,
      (SELECT count(*) FROM orchestration_v2_projection_turn_items) AS items,
      (SELECT count(*) FROM orchestration_v2_effect_outbox) AS effects
  `;
  return work;
});

const eventsAfter = Effect.fnUntraced(function* (sequence: number) {
  const sql = yield* SqlClient.SqlClient;
  return yield* sql<{ readonly stream_id: string; readonly event_type: string }>`
    SELECT stream_id, event_type FROM orchestration_events
    WHERE sequence > ${sequence} ORDER BY sequence
  `;
});

it.effect("moves saved limits once, without activity, work or a changed limit", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const old = [
      yield* saveThread("claude", "claudeAgent", { autoCompactLimit: 200_000 }),
      yield* saveThread("claude-both", "claudeAgent", {
        autoCompactLimit: 200_000,
        codexNativeAutoCompactLimit: 300_000,
      }),
      yield* saveThread("codex-archived", "codex", {
        autoCompactLimit: 250_000,
        archivedAt: savedAt,
      }),
      yield* saveThread("codex-settled", "codex", {
        codexNativeAutoCompactLimit: 350_000,
        settledOverride: "settled",
        settledAt: savedAt,
      }),
      yield* saveThread("claude-broken", "claudeAgent", {
        autoCompactLimit: 200_000,
        providerInstanceId: brokenClaude,
        modelSelection: { instanceId: brokenClaude, model: "test" },
      }),
      // Set by this version while an old field was still there.
      yield* saveThread("newer", "claudeAgent", {
        autoCompactLimit: 200_000,
        compactionLimits: { reminder: 260_000 },
      }),
    ];
    yield* saveThread("cleared", "claudeAgent", { autoCompactLimit: null });
    yield* saveThread("deleted", "claudeAgent", { autoCompactLimit: 200_000, deletedAt: savedAt });
    const before = yield* Effect.forEach(old, projections.getThread);
    const work = yield* readWork;
    const sequence = yield* sink.latestSequence();

    expect(yield* moveCompactionLimits()).toEqual({ moved: old.length, left: 0 });

    const after = yield* Effect.forEach(old, projections.getThread);
    expect(after.map(limitsOf)).toEqual(before.map(limitsOf));
    expect(after.map(({ compactionLimits }) => compactionLimits)).toEqual([
      { reminder: 200_000, autoCompact: "off", provider: 200_000 },
      { reminder: 200_000, autoCompact: "off", provider: 300_000 },
      { reminder: 250_000, autoCompact: "off", provider: "off" },
      { autoCompact: "off", provider: 350_000 },
      { reminder: 200_000, autoCompact: "off", provider: 200_000 },
      { reminder: 260_000 },
    ]);
    // Nothing but the limits changed: not the activity time, the archive or the settlement.
    expect(after).toEqual(
      before.map((thread, index) => ({
        ...thread,
        compactionLimits: after[index]!.compactionLimits,
        autoCompactLimit: null,
        codexNativeAutoCompactLimit: null,
      })),
    );
    // The workers that start, wake, compact or settle a thread do not react to this event.
    expect(yield* eventsAfter(sequence)).toEqual(
      old.map((threadId) => ({ stream_id: threadId, event_type: "thread.tags-updated" })),
    );
    expect(yield* readWork).toEqual(work);

    const moved = yield* sink.latestSequence();
    expect(yield* moveCompactionLimits()).toEqual({ moved: 0, left: 0 });
    expect(yield* sink.latestSequence()).toBe(moved);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("keeps limits that were set after the move listed the thread", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const threadId = yield* saveThread("raced", "claudeAgent", { autoCompactLimit: 200_000 });
    const chosen: CompactionLimitsPatch = { reminder: 220_000, provider: 500_000 };
    let changed = 0;
    const racing = Orchestrator.OrchestratorV2.of({
      ...orchestrator,
      dispatch: (command) =>
        orchestrator
          .dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("user:limits"),
            threadId,
            compactionLimits: chosen,
          })
          .pipe(
            Effect.andThen(sink.latestSequence()),
            Effect.tap((sequence) => Effect.sync(() => void (changed = sequence))),
            Effect.orDie,
            Effect.andThen(orchestrator.dispatch(command)),
          ),
    });

    expect(
      yield* moveCompactionLimits().pipe(
        Effect.provideService(Orchestrator.OrchestratorV2, racing),
      ),
    ).toEqual({ moved: 0, left: 0 });

    expect((yield* projections.getThread(threadId)).compactionLimits).toEqual({
      ...chosen,
      autoCompact: "off",
    });
    expect(changed).toBeGreaterThan(0);
    expect(yield* sink.latestSequence()).toBe(changed);
  }).pipe(Effect.provide(layerTest)),
);
