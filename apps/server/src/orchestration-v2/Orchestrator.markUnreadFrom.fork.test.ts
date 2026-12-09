import { assert, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  CommandId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";

const instanceId = ProviderInstanceId.make("codex");
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed for read state"),
} as ProviderAdapter.ProviderAdapterV2["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  layerDatabase,
  ProjectStore.layer.pipe(Layer.provide(layerDatabase)),
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
  EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "mark-unread-from" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { databaseLayer: layerDatabase, runEffectWorker: false },
  ),
);

it.effect("marks a thread unread from a point, before or after its watermark", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:mark-unread-from");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-mark-unread-from"),
      threadId,
      projectId: ProjectId.make("project:mark-unread-from"),
      title: "Read state",
      modelSelection: { instanceId, model: "gpt-5.1-codex" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const now = yield* DateTime.now;
    yield* orchestrator.dispatch({
      type: "thread.visit",
      commandId: CommandId.make("visit-mark-unread-from"),
      threadId,
      visitedAt: DateTime.formatIso(now),
    });
    // No completed run is needed, and the marker may move either way: the point itself is unread.
    for (const [step, offsetMinutes] of [-10, -20, -5].entries()) {
      const unreadFrom = DateTime.add(now, { minutes: offsetMinutes });
      yield* orchestrator.dispatch({
        type: "thread.mark-unread",
        commandId: CommandId.make(`mark-unread-from-${step}`),
        threadId,
        unreadFrom: DateTime.formatIso(unreadFrom),
      });
      assert.deepEqual(
        (yield* projections.getThread(threadId)).lastVisitedAt,
        DateTime.subtract(unreadFrom, { milliseconds: 1 }),
      );
    }
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a typed send marks the thread read up to it; agent and server sends do not", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:typed-send-read");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-typed-send-read"),
      threadId,
      projectId: ProjectId.make("project:typed-send-read"),
      title: "Read on send",
      modelSelection: { instanceId, model: "gpt-5.1-codex" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const send = (
      name: string,
      createdBy: "user" | "agent",
      creationSource: "web" | "mcp" | "server",
      scheduledTaskId?: ScheduledTaskId,
    ) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`send-${name}`),
        threadId,
        messageId: MessageId.make(`send-${name}`),
        text: name,
        attachments: [],
        dispatchMode: { type: "defer_start" },
        createdBy,
        creationSource,
        ...(scheduledTaskId ? { scheduledTaskId } : {}),
      });
    yield* send("first", "user", "web");
    yield* TestClock.adjust("1 minute");
    yield* send("typed", "user", "web");
    const readUpTo = DateTime.subtract(yield* DateTime.now, { milliseconds: 1 });
    assert.deepEqual((yield* projections.getThread(threadId)).lastVisitedAt, readUpTo);
    for (const [name, createdBy, creationSource, scheduledTaskId] of [
      ["agent", "agent", "mcp", undefined],
      ["resend", "user", "server", undefined],
      // Scheduled tasks made in the UI keep "user"/"web" attribution.
      ["scheduled", "user", "web", ScheduledTaskId.make("task:typed-send-read")],
    ] as const) {
      yield* TestClock.adjust("1 minute");
      yield* send(name, createdBy, creationSource, scheduledTaskId);
      assert.deepEqual((yield* projections.getThread(threadId)).lastVisitedAt, readUpTo);
    }
  }).pipe(Effect.provide(layerTest)),
);
