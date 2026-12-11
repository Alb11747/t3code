import { assert, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  CommandId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  RouterAccountAlias,
  ThreadId,
  UsageLimitSourceId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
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
const modelSelection = { instanceId, model: "gpt-5.1-codex" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed for account choices"),
} as ProviderAdapter.ProviderAdapterV2["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  layerDatabase,
  ProjectStore.layer.pipe(Layer.provide(layerDatabase)),
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
  EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "account-choice" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { databaseLayer: layerDatabase, runEffectWorker: false },
  ),
);

const choice = {
  sourceId: UsageLimitSourceId.make("hub"),
  account: RouterAccountAlias.make("account-1111111111111111"),
  stall: false,
  instanceId,
};

// The quota router keeps the newest version per thread (router rule `account-choice`), so every
// change must stamp a strictly newer one, and only a change does.
it.effect("stamps a version on every account-choice change and only then", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-12-11T00:00:00.000Z"));
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:account-versions");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-account-versions"),
      threadId,
      projectId: ProjectId.make("project:account"),
      title: "Account versions",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      accountChoice: choice,
    });
    const version = () =>
      projections.getThread(threadId).pipe(Effect.map((thread) => thread.accountChoiceAt));
    let step = 0;
    const set = (fields: object) =>
      orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make(`account-version-${++step}`),
        threadId,
        accountChoice: choice,
        ...fields,
      });
    // A thread created with a choice stamps its creation time.
    assert.equal(yield* version(), "2026-12-11T00:00:00.000Z");
    // The same clock millisecond still moves the version forward on a change.
    yield* set({ accountChoice: { ...choice, stall: true } });
    assert.equal(yield* version(), "2026-12-11T00:00:00.001Z");
    // An unchanged choice and an alias rename keep it.
    yield* TestClock.adjust("1 minute");
    yield* set({ accountChoice: { ...choice, stall: true } });
    assert.equal(yield* version(), "2026-12-11T00:00:00.001Z");
    yield* set({
      accountChoice: {
        ...choice,
        stall: true,
        account: RouterAccountAlias.make("account-2222222222222222"),
      },
      keepVersion: true,
    });
    assert.equal(yield* version(), "2026-12-11T00:00:00.001Z");
    // Returning to Automatic is a change.
    yield* set({ accountChoice: null });
    assert.equal(yield* version(), "2026-12-11T00:01:00.000Z");
    // An explicit set over another client's newer override stamps above it, changed or not.
    const newer = Date.parse("2026-12-12T00:00:00.000Z");
    yield* set({ accountChoice: null, restampAbove: newer });
    assert.equal(yield* version(), "2026-12-12T00:00:00.001Z");
  }).pipe(Effect.provide(layerTest)),
);
