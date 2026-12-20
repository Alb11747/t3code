import { assert, it } from "@effect/vitest";
import {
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
const codex = ProviderInstanceId.make("codex");

const layer = RuntimePolicy.layerFromProjectStore.pipe(
  Layer.provide(AgentSourceControlEnvironment.layerNone),
  Layer.provide(
    ServerSettings.layerTest({
      // The environment-wide copy must not outrank an instance's per-model map.
      defaultAutoCompactLimits: { codex: 900_000 },
      projectSettingsOverrides: {
        [projectId]: { defaultAutoCompactLimits: { claudeAgent: 400_000 } },
      },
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
          driverKind: ProviderDriverKind.make(instanceId === claude ? "claudeAgent" : "codex"),
          snapshot: { getSnapshot: Effect.succeed({}) },
        } as unknown as ProviderInstance),
      listInstances: Effect.succeed([]),
      listUnavailable: Effect.succeed([]),
      streamChanges: Stream.empty,
      subscribeChanges: Effect.never,
    }),
  ),
  Layer.provide(Layer.mock(ProjectStore.ProjectStoreV2)({})),
);

const thread = (input: {
  readonly projectId: ProjectId;
  readonly instanceId: ProviderInstanceId;
  readonly autoCompactLimit?: number;
  readonly codexNativeAutoCompactLimit?: number | null;
}) =>
  ({
    id: ThreadId.make("thread:compact-default"),
    projectId: input.projectId,
    providerInstanceId: input.instanceId,
    modelSelection: { instanceId: input.instanceId, model: "model" },
    runtimeMode: "full-access",
    interactionMode: "default",
    // A worktree path skips the project lookup, which this test does not cover.
    worktreePath: "/worktree",
    ...(input.autoCompactLimit === undefined ? {} : { autoCompactLimit: input.autoCompactLimit }),
    ...(input.codexNativeAutoCompactLimit === undefined
      ? {}
      : { codexNativeAutoCompactLimit: input.codexNativeAutoCompactLimit }),
  }) as unknown as OrchestrationV2AppThread;

it.layer(layer)("RuntimePolicyV2 project compaction default", (it) => {
  it.effect("uses the thread's limit, then its project's for the driver, then none", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const limitFor = (input: Parameters<typeof thread>[0]) =>
        policy
          .resolve({ thread: thread(input), modelSelection: thread(input).modelSelection })
          .pipe(Effect.map((resolved) => resolved.autoCompactLimit));

      assert.equal(
        yield* limitFor({ projectId, instanceId: claude, autoCompactLimit: 250_000 }),
        250_000,
      );
      // Any instance of the driver inherits it.
      assert.equal(yield* limitFor({ projectId, instanceId: claude }), 400_000);
      // No project value for Codex, and the environment-wide one is ignored.
      assert.isUndefined(yield* limitFor({ projectId, instanceId: codex }));
      assert.isUndefined(yield* limitFor({ projectId: otherProjectId, instanceId: claude }));
    }),
  );

  it.effect("passes only the thread's own Codex native limit, with no default", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const resolve = (input: Parameters<typeof thread>[0]) =>
        policy.resolve({ thread: thread(input), modelSelection: thread(input).modelSelection });
      const limited = yield* resolve({
        projectId,
        instanceId: codex,
        codexNativeAutoCompactLimit: 300_000,
      });
      assert.equal(limited.codexNativeAutoCompactLimit, 300_000);
      assert.isUndefined(limited.autoCompactLimit);
      const cleared = yield* resolve({
        projectId,
        instanceId: codex,
        codexNativeAutoCompactLimit: null,
      });
      assert.notProperty(cleared, "codexNativeAutoCompactLimit");
      // A project's threshold default never becomes Codex's native limit.
      assert.notProperty(
        yield* resolve({ projectId, instanceId: claude }),
        "codexNativeAutoCompactLimit",
      );
    }),
  );
});
