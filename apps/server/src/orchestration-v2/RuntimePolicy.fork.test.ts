import { assert, it } from "@effect/vitest";
import {
  DEFAULT_COMPACTION_RULES,
  type OrchestrationV2AppThread,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as ServerSettings from "../serverSettings.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as AgentSourceControlEnvironment from "../sourceControl/AgentSourceControlEnvironment.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";

const projectId = ProjectId.make("project:compact-default");
const otherProjectId = ProjectId.make("project:other");
const claude = ProviderInstanceId.make("claudeWork");
const claudeDriver = ProviderDriverKind.make("claudeAgent");
const codex = ProviderInstanceId.make("codex");

const layer = RuntimePolicy.layerFromProjectStore.pipe(
  Layer.provide(AgentSourceControlEnvironment.layerNone),
  Layer.provide(
    ServerSettings.layerTest({
      compactionRules: [
        ...DEFAULT_COMPACTION_RULES,
        { match: { projectId, driver: claudeDriver }, limits: { provider: 450_000 } },
        { match: { projectId, threadType: "coordinator" }, limits: { provider: 500_000 } },
        { match: { model: "astra" }, limits: { reminder: 150_000 } },
      ],
    }),
  ),
  Layer.provide(
    Layer.mock(WorkspaceFolders.WorkspaceFolders)({
      forThread: () => Effect.succeed({ folders: [], extraRoots: [] }),
    }),
  ),
  Layer.provide(
    Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
      getInstance: (instanceId) =>
        Effect.succeed({
          driverKind: instanceId === claude ? claudeDriver : ProviderDriverKind.make("codex"),
          snapshot: {
            getSnapshot: Effect.succeed({
              models: [{ slug: "gpt-6.3-astra", aliases: ["astra"] }],
            }),
          },
        } as unknown as ProviderInstance),
      listInstances: Effect.succeed([]),
      listUnavailable: Effect.succeed([]),
      streamChanges: Stream.empty,
      subscribeChanges: Effect.never,
    }),
  ),
  Layer.provide(Layer.mock(ProjectStore.ProjectStoreV2)({})),
);

const thread = (instanceId: ProviderInstanceId, fields: Partial<OrchestrationV2AppThread> = {}) =>
  ({
    id: ThreadId.make("thread:compact-default"),
    projectId: otherProjectId,
    providerInstanceId: instanceId,
    modelSelection: { instanceId, model: "model" },
    lineage: { relationshipToParent: null },
    runtimeMode: "full-access",
    interactionMode: "default",
    // A worktree path skips the project lookup, which this test does not cover.
    worktreePath: "/worktree",
    ...fields,
  }) as unknown as OrchestrationV2AppThread;

const resolve = (input: OrchestrationV2AppThread, includeWorkspace?: boolean) =>
  Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const resolved = yield* policy.resolve({
      thread: input,
      modelSelection: input.modelSelection,
      ...(includeWorkspace === undefined ? {} : { includeWorkspace }),
    });
    const { reminder, autoCompact, provider } = resolved.compactionLimits ?? {};
    return [reminder, autoCompact, provider];
  });

it.layer(layer)("RuntimePolicyV2 compaction limits", (it) => {
  it.effect("takes a thread type's provider limit on Claude and Codex, and no other thread's", () =>
    Effect.gen(function* () {
      const coordinator = { routerCoordinator: true };
      for (const instance of [claude, codex]) {
        assert.deepEqual(
          yield* resolve(thread(instance, coordinator)),
          [200_000, 300_000, 400_000],
        );
      }
      assert.deepEqual(yield* resolve(thread(claude)), [200_000, "off", "off"]);
      assert.deepEqual(yield* resolve(thread(codex)), [120_000, "off", "off"]);
      // The turn-end check reads the policy without its workspace.
      assert.deepEqual(
        yield* resolve(thread(codex, coordinator), false),
        [200_000, 300_000, 400_000],
      );
    }),
  );

  it.effect("uses the most specific rule for each limit, and a model by its alias", () =>
    Effect.gen(function* () {
      assert.deepEqual(yield* resolve(thread(claude, { projectId })), [200_000, "off", 450_000]);
      assert.deepEqual(
        yield* resolve(thread(claude, { projectId, routerCoordinator: true })),
        [200_000, 300_000, 500_000],
      );
      const modelSelection = { instanceId: codex, model: "gpt-6.3-astra" };
      assert.deepEqual(yield* resolve(thread(codex, { modelSelection })), [150_000, "off", "off"]);
    }),
  );

  it.effect("carries an older thread's one number to Claude as its provider limit too", () =>
    Effect.gen(function* () {
      const older = (autoCompactLimit: number | null) =>
        resolve(thread(claude, { autoCompactLimit, routerCoordinator: true }));
      assert.deepEqual(yield* older(250_000), [250_000, "off", 250_000]);
      assert.deepEqual(yield* older(null), [200_000, 300_000, 400_000]);
    }),
  );

  // Incident: a Codex thread's 200k reminder became Claude's 200k compaction limit when the thread
  // moved to Claude, which compacted it three times in 50 minutes, each in the middle of a turn.
  it.effect("keeps all three limits from Codex to Claude and back", () =>
    Effect.gen(function* () {
      const saved = { reminder: 200_000, autoCompact: 300_000, provider: 400_000 };
      for (const instance of [codex, claude, codex]) {
        assert.deepEqual(
          yield* resolve(thread(instance, { compactionLimits: saved })),
          [200_000, 300_000, 400_000],
        );
      }
      const older = { autoCompactLimit: 200_000, codexNativeAutoCompactLimit: 300_000 };
      for (const instance of [codex, claude]) {
        assert.deepEqual(yield* resolve(thread(instance, older)), [200_000, "off", 300_000]);
      }
    }),
  );
});

it.layer(layer)("RuntimePolicyV2 prompt helpers", (it) => {
  it.effect("marks a helper for a driver that can enforce it and refuses any other", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const helper = (instanceId: ProviderInstanceId) => {
        const input = thread(instanceId, {
          interactionMode: "plan",
          lineage: {
            parentThreadId: ThreadId.make("thread:parent"),
            relationshipToParent: "fork",
            rootThreadId: ThreadId.make("thread:parent"),
            sideChat: true,
            promptHelper: true,
          },
        });
        return policy.resolve({ thread: input, modelSelection: input.modelSelection });
      };
      const resolved = yield* helper(claude);
      assert.isTrue(resolved.promptHelper);
      assert.equal(resolved.interactionMode, "default");
      const refused = yield* helper(codex).pipe(Effect.flip);
      assert.instanceOf(refused, RuntimePolicy.RuntimePolicyResolveError);
    }),
  );
});
