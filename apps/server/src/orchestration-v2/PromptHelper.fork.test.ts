import { expect, it } from "@effect/vitest";
import { CommandId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { isListedThreadLineage } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const instanceId = ProviderInstanceId.make("codex");
const layerTest = ProviderReplayHarness.layerWithRegistry(
  { name: "prompt-helper" },
  ProviderAdapterRegistry.layerFromAdapters([
    {
      instanceId,
      driver: ProviderDriverKind.make("codex"),
      getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
      openSession: () => Effect.die("no provider process is needed"),
    } as ProviderAdapter.ProviderAdapter["Service"],
  ]),
  { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false },
);

it.effect("keeps a draft's helper with the thread the draft becomes", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const draftId = ThreadId.make("thread:draft");
    const helperId = ThreadId.make("thread:helper");
    const create = (threadId: ThreadId, helper: { readonly promptHelperFor?: ThreadId }) =>
      orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`create:${threadId}`),
        projectId: ProjectId.make("project:prompt-helper"),
        threadId,
        title: threadId,
        modelSelection: { instanceId, model: "test" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
        ...helper,
      });
    const helper = orchestrator
      .getThreadProjection(helperId)
      .pipe(Effect.map(({ thread }) => thread));

    // The helper runs while the draft is still only on the client.
    yield* create(helperId, { promptHelperFor: draftId });
    expect(isListedThreadLineage((yield* helper).lineage)).toBe(false);
    yield* create(draftId, {});
    expect(yield* orchestrator.getPromptHelpers(draftId)).toEqual([
      { id: helperId, title: helperId },
    ]);

    const change = (type: "thread.archive" | "thread.unarchive" | "thread.delete") =>
      orchestrator.dispatch({ type, commandId: CommandId.make(type), threadId: draftId });
    yield* change("thread.archive");
    expect((yield* helper).archivedAt).not.toBeNull();
    yield* change("thread.unarchive");
    expect((yield* helper).archivedAt).toBeNull();
    yield* change("thread.delete");
    expect(yield* orchestrator.getPromptHelpers(draftId)).toEqual([]);
    expect((yield* helper).deletedAt).not.toBeNull();
  }).pipe(Effect.provide(layerTest)),
);
