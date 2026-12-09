import { AcpTransportError } from "effect-acp/errors";
import { CODEX_USAGE_RECHECK_MS } from "@t3tools/shared/usageLimits";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it, vi } from "vite-plus/test";
import { it as effectIt } from "@effect/vitest";
import {
  CheckpointScopeId,
  CommandId,
  ContextHandoffId,
  ContextTransferId,
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  EventId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  GitCommandError,
  MessageId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSetupError,
  RunAttemptId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  UsageLimitSourceId,
  ProjectId,
  WORKSPACE_MISSING_ERROR_CODE,
  missingWorkspaceMessage,
  type OrchestrationV2Checkpoint,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2TurnItem,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  expandAssistantCitationsForProvider,
  serializeAssistantCitation,
} from "@t3tools/shared/assistantCitations";
import * as ServerConfig from "../config.ts";
import {
  withCheckpointRestoreReservation,
  withWorkspaceLease,
} from "../workspace/workspaceLease.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import {
  layerThreadWorktreeRestore,
  ThreadWorktreeRestore,
} from "../workspace/restoreMissingWorktree.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import { layerNoTaskFolders, layerRealGit } from "./ProviderTurnStartService.testkit.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ProviderAuthService from "../provider/ProviderAuthService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ClaudePacing from "../usage/ClaudePacing.fork.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import { codexRouteKey } from "../usage/CodexRouteAdmission.fork.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import { withInlineContext } from "./ContextHandoffDelivery.ts";
import * as EventSink from "./EventSink.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as CheckpointRollbackService from "./CheckpointRollbackService.ts";
import * as ProviderTurnControlService from "./ProviderTurnControlService.ts";
import * as RunFinalizationService from "./RunFinalizationService.ts";
import * as RuntimeRequestService from "./RuntimeRequestService.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ThreadTitleRegenerationService from "./ThreadTitleRegenerationService.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ProviderTurnStart from "./ProviderTurnStartService.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as ProviderUsageAnalytics from "../telemetry/ProviderUsageAnalytics.ts";
import * as ThreadAccountRouting from "../provider/ThreadAccountRouting.fork.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";

const isDomainEvent = Schema.is(OrchestrationV2DomainEvent);

const managedWorktreesDir = "/tmp/provider-turn-start-worktrees";
// fs.realpath applies `..` and `.` before following symlinks.
const normalize = (target: string) => {
  const parts: Array<string> = [];
  for (const part of target.split("/")) {
    if (part === "..") parts.pop();
    else if (part !== "" && part !== ".") parts.push(part);
  }
  return `/${parts.join("/")}`;
};
const layerWorktreeLocation = (
  worktreesDir = managedWorktreesDir,
  path?: Path.Path,
  codexPaused?: () => boolean,
  usageLimitSources?: (typeof DEFAULT_SERVER_SETTINGS)["usageLimitSources"],
) =>
  Layer.mergeAll(
    path === undefined ? Path.layer : Layer.succeed(Path.Path, path),
    NodeCrypto.layer,
    Layer.mock(ServerConfig.ServerConfig)({
      worktreesDir,
      stateDir: "/tmp/provider-turn-start-state",
    } as ServerConfig.ServerConfig["Service"]),
    codexPaused === undefined && usageLimitSources === undefined
      ? ServerSettings.layerTest()
      : Layer.mock(ServerSettings.ServerSettingsService)({
          getSettings: Effect.sync(() => ({
            ...DEFAULT_SERVER_SETTINGS,
            codexPaused: codexPaused?.() ?? DEFAULT_SERVER_SETTINGS.codexPaused,
            usageLimitSources: usageLimitSources ?? DEFAULT_SERVER_SETTINGS.usageLimitSources,
          })),
        }),
  );

function startWithMissingWorktree(
  worktreePath: string,
  realPaths: Record<string, string> = {
    [managedWorktreesDir]: managedWorktreesDir,
    [`${managedWorktreesDir}/project`]: `${managedWorktreesDir}/project`,
  },
  createWorktreeFailure?: GitCommandError,
) {
  const threadId = ThreadId.make("thread_provider_turn_start_projection_failure");
  const runId = RunId.make("run_provider_turn_start_projection_failure");
  const attemptId = RunAttemptId.make("attempt_provider_turn_start_projection_failure");
  const rootNodeId = NodeId.make("node_provider_turn_start_projection_failure");
  const providerThreadId = ProviderThreadId.make(
    "provider_thread_provider_turn_start_projection_failure",
  );
  const providerSessionId = ProviderSessionId.make(
    "provider_session_provider_turn_start_projection_failure",
  );
  const messageId = MessageId.make("message_provider_turn_start_projection_failure");
  const checkpointScopeId = CheckpointScopeId.make(
    "checkpoint_scope_provider_turn_start_projection_failure",
  );
  const projection = {
    thread: {
      id: threadId,
      projectId: ProjectId.make("project_provider_turn_start_projection_failure"),
      branch: "feature/restore",
      worktreePath,
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    },
    runs: [
      {
        id: runId,
        status: "starting",
        rootNodeId,
        activeAttemptId: attemptId,
        providerThreadId,
        userMessageId: messageId,
        ordinal: 2,
      },
    ],
    nodes: [{ id: rootNodeId, checkpointScopeId }],
    attempts: [{ id: attemptId }],
    providerThreads: [{ id: providerThreadId, providerSessionId }],
    messages: [{ id: messageId, text: "Continue", attachments: [] }],
    providerTurns: [],
    checkpointScopes: [{ id: checkpointScopeId }],
    contextHandoffs: [],
    contextTransfers: [],
    turnItems: [],
  } as unknown as OrchestrationV2ThreadProjection;
  let projectionReadCount = 0;
  const writeIfRunCurrent = vi.fn(() =>
    Effect.succeed({ committed: true, storedEvents: [] } as never),
  );
  const startRootRun = vi.fn(() => Effect.void);
  const pruneWorktrees = vi.fn(() => Effect.void);
  let worktreeExists = false;
  const createWorktree = vi.fn(() =>
    createWorktreeFailure === undefined
      ? Effect.sync(() => {
          worktreeExists = true;
          return {} as never;
        })
      : Effect.fail(createWorktreeFailure),
  );
  const listLocalBranchNames = vi.fn(() => Effect.succeed(["feature/restore"]));
  const layer = ProviderTurnStart.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        ThreadCommandExecutor.layer,
        Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({
          runForThread: () => Effect.succeed({ status: "no-script" }),
        }),
        Layer.mock(ThreadWorktreeRestore)({
          markSetupPending: () => Effect.void,
          pendingSetup: () => Effect.undefined,
          setupDone: () => Effect.void,
          runSetupOnce: (_worktreePath, setup) => setup,
        }),
        Layer.mock(ContextHandoffService.ContextHandoffServiceV2)({}),
        Layer.mock(EventSink.EventSinkV2)({ writeIfRunCurrent }),
        IdAllocator.layer,
        Layer.mock(TurnItemPositionStore.TurnItemPositionStoreV2)({}),
        FileSystem.layerNoop({
          exists: () => Effect.succeed(worktreeExists),
          realPath: (target: string) => {
            const resolved = realPaths[normalize(target)];
            return resolved === undefined
              ? Effect.fail(
                  PlatformError.systemError({
                    _tag: "NotFound",
                    module: "FileSystem",
                    method: "realPath",
                    pathOrDescriptor: target,
                  }),
                )
              : Effect.succeed(resolved);
          },
        }),
        layerWorktreeLocation(),
        layerNoTaskFolders,
        Layer.mock(GitWorkflow.GitWorkflowService)({
          pruneWorktrees,
          createWorktree,
          listLocalBranchNames,
        }),
        Layer.mock(ProjectService.ProjectService)({
          getById: () =>
            Effect.succeedSome({ workspaceRoot: "/tmp/provider-turn-start-project" } as never),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getForkSourceRunIds: () => Effect.succeed(projection.runs.map((run) => run.id)),
          getThreadRecords: () => {
            projectionReadCount += 1;
            return Effect.succeed(projection);
          },
          getTurnStartContext: () => {
            projectionReadCount += 1;
            return Effect.succeed({
              ...projection,
              routableSubagents: (projection.subagents ?? [])
                .filter(
                  (subagent) =>
                    subagent.origin === "provider_native" && subagent.status === "completed",
                )
                .map(({ childThreadId, providerThreadId }) => ({
                  childThreadId,
                  providerThreadId,
                })),
              hasConversation: projection.messages.some(
                (m) =>
                  m.role === "user" &&
                  (m.text.trim().toLowerCase() !== "/compact" || m.attachments.length > 0),
              ),
            });
          },
          getInheritedBackgroundTurnItems: () => {
            projectionReadCount += 1;
            return Effect.fail(
              new ProjectionStore.ProjectionStoreReadError({
                threadId,
                cause: "simulated inherited-background projection failure",
              }),
            );
          },
          getThread: () => Effect.succeed(projection.thread),
        }),
        Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({}),
        Layer.mock(ProviderAuthService.ProviderAuthService)({
          tryHandlePromptCommand: () => Effect.succeed(false),
        }),
        Layer.mock(RunExecutionService.RunExecutionServiceV2)({ startRootRun }),
        Layer.mock(RuntimePolicy.RuntimePolicyV2)({}),
      ),
    ),
  );

  const start = Effect.gen(function* () {
    return yield* (yield* ProviderTurnStart.ProviderTurnStartServiceV2)
      .start({ threadId, runId, willRetry: true })
      .pipe(Effect.flip);
  }).pipe(Effect.provide(layer), Effect.runPromise);
  const startOnce = Effect.gen(function* () {
    return yield* (yield* ProviderTurnStart.ProviderTurnStartServiceV2).start({ threadId, runId });
  }).pipe(Effect.provide(layer), Effect.runPromiseExit);
  return {
    start,
    startOnce,
    pruneWorktrees,
    createWorktree,
    writeIfRunCurrent,
    startRootRun,
    projectionReads: () => projectionReadCount,
  };
}

it.each([
  {
    label: "<managed>/<repo>/<branch>",
    worktreePath: `${managedWorktreesDir}/project/feature-restore`,
    recreated: true,
  },
  {
    label: "the real path of a symlinked managed folder",
    worktreePath: "/real-worktrees/project/feature-restore",
    realPaths: { [managedWorktreesDir]: "/real-worktrees", "/real-worktrees": "/real-worktrees" },
    recreated: true,
  },
  {
    label: "a path outside the managed folder",
    worktreePath: "/tmp/provider-turn-start-project/.git/hooks",
    recreated: false,
  },
  {
    label: "a symlink inside the managed folder that leads out",
    worktreePath: `${managedWorktreesDir}/project/hooks`,
    realPaths: {
      [managedWorktreesDir]: managedWorktreesDir,
      [`${managedWorktreesDir}/project`]: "/tmp/provider-turn-start-project/.git",
    },
    recreated: false,
  },
  {
    label: "a folder nested below a worktree",
    worktreePath: `${managedWorktreesDir}/project/feature-restore/link/hooks`,
    recreated: false,
  },
  {
    label: "'..' out of the managed folder",
    worktreePath: `${managedWorktreesDir}/project/../../outside`,
    recreated: false,
  },
  { label: "a relative path", worktreePath: "project/feature-restore", recreated: false },
])("recreates a missing worktree only at the managed location: $label", async (input) => {
  const harness = startWithMissingWorktree(input.worktreePath, input.realPaths);
  await harness.start;
  expect(harness.createWorktree).toHaveBeenCalledTimes(input.recreated ? 1 : 0);
});

const restoreLeaseExists = vi.fn(() => Effect.succeed(false));
const restoreLeaseCreateWorktree = vi.fn(() => Effect.succeed({} as never));
const restoreLeaseFiles = new Set<string>();
// Each build is a server start over the same disk.
const layerRestoreLeaseTest = () =>
  layerThreadWorktreeRestore.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerNoTaskFolders,
        Layer.succeed(FileSystem.FileSystem, {
          exists: (target: string) =>
            restoreLeaseFiles.has(target) ? Effect.succeed(true) : restoreLeaseExists(),
          realPath: (target: string) => Effect.succeed(normalize(target)),
          makeDirectory: () => Effect.void,
          writeFileString: (target: string) => Effect.sync(() => restoreLeaseFiles.add(target)),
          remove: (target: string) =>
            restoreLeaseFiles.delete(target)
              ? Effect.void
              : Effect.fail(
                  PlatformError.systemError({
                    _tag: "NotFound",
                    module: "FileSystem",
                    method: "remove",
                    pathOrDescriptor: target,
                  }),
                ),
        } as never),
        layerWorktreeLocation(),
        Layer.mock(GitWorkflow.GitWorkflowService)({
          pruneWorktrees: () => Effect.void,
          createWorktree: restoreLeaseCreateWorktree,
          listLocalBranchNames: () => Effect.succeed(["feature/restore"]),
        }),
        Layer.mock(ProjectService.ProjectService)({
          getById: () =>
            Effect.succeedSome({ workspaceRoot: "/tmp/provider-turn-start-project" } as never),
        }),
      ),
    ),
  );

effectIt.effect("restores a missing worktree before a send only under the workspace lease", () =>
  Effect.gen(function* () {
    const worktreePath = `${managedWorktreesDir}/project/feature-restore`;
    const projectId = ProjectId.make("project_send_restore_lease");
    const { restore } = yield* ThreadWorktreeRestore;
    yield* withWorkspaceLease(
      worktreePath,
      Effect.gen(function* () {
        const restoring = yield* restore({
          id: ThreadId.make("thread_send_restore_lease"),
          projectId,
          worktreePath,
          branch: "feature/restore",
        }).pipe(Effect.forkChild({ startImmediately: true }));
        expect(restoreLeaseExists).not.toHaveBeenCalled();
        return restoring;
      }),
    ).pipe(Effect.flatMap(Fiber.join));
    expect(restoreLeaseCreateWorktree).toHaveBeenCalledTimes(1);
    // Turn start finds the checkout present and runs setup from this hand-over, after a restart
    // too, until setup succeeds.
    const { pendingSetup, setupDone } = yield* ThreadWorktreeRestore.pipe(
      Effect.provide(layerRestoreLeaseTest()),
    );
    expect(yield* pendingSetup({ projectId, worktreePath })).toMatchObject({ worktreePath });
    expect(yield* pendingSetup({ projectId, worktreePath })).toMatchObject({ worktreePath });
    yield* setupDone(worktreePath);
    expect(yield* pendingSetup({ projectId, worktreePath })).toBeUndefined();
  }).pipe(Effect.provide(layerRestoreLeaseTest())),
);

effectIt.effect("hands a checkout left by a failed recreate to the next restore for setup", () => {
  const worktreePath = `${managedWorktreesDir}/project/feature-restore`;
  let checkedOut = false;
  const pendingSetupMarkers = new Set<string>();
  const createWorktree = vi.fn(() => {
    checkedOut = true;
    return Effect.fail(
      new GitCommandError({
        operation: "GitVcsDriver.createWorktree",
        command: "git worktree add",
        cwd: "/tmp/provider-turn-start-project",
        detail: "git worktree add failed: the post-checkout hook failed",
      }),
    );
  });
  return Effect.gen(function* () {
    const { restore, pendingSetup, setupDone } = yield* ThreadWorktreeRestore;
    const projectId = ProjectId.make("project_failed_hook_restore");
    const retry = {
      id: ThreadId.make("thread_failed_hook_restore"),
      projectId,
      worktreePath,
      branch: "feature/restore",
    };
    const failed = yield* restore(retry).pipe(Effect.flip);
    expect(failed._tag).toBe("WorktreeRecreateError");
    expect(yield* pendingSetup({ projectId, worktreePath })).toBeUndefined();
    // The kept checkout is reused, never removed or created again.
    yield* restore(retry);
    expect(createWorktree).toHaveBeenCalledTimes(1);
    expect(yield* pendingSetup({ projectId, worktreePath })).toMatchObject({ worktreePath });
    yield* setupDone(worktreePath);
    yield* restore(retry);
    expect(yield* pendingSetup({ projectId, worktreePath })).toBeUndefined();
  }).pipe(
    Effect.provide(
      layerThreadWorktreeRestore.pipe(
        Layer.provide(
          Layer.mergeAll(
            layerNoTaskFolders,
            Layer.succeed(FileSystem.FileSystem, {
              exists: (target: string) =>
                Effect.sync(() =>
                  target.startsWith(worktreePath) ? checkedOut : pendingSetupMarkers.has(target),
                ),
              realPath: (target: string) => Effect.succeed(normalize(target)),
              readFileString: (target: string) =>
                Effect.fail(
                  PlatformError.systemError({
                    _tag: "NotFound",
                    module: "FileSystem",
                    method: "readFileString",
                    pathOrDescriptor: target,
                  }),
                ),
              makeDirectory: () => Effect.void,
              writeFileString: (target: string) =>
                Effect.sync(() => pendingSetupMarkers.add(target)),
              remove: (target: string) => Effect.sync(() => pendingSetupMarkers.delete(target)),
            } as never),
            layerWorktreeLocation(),
            Layer.mock(GitWorkflow.GitWorkflowService)({
              pruneWorktrees: () => Effect.void,
              createWorktree,
              listLocalBranchNames: () => Effect.succeed(["feature/restore"]),
            }),
            Layer.mock(ProjectService.ProjectService)({
              getById: () =>
                Effect.succeedSome({ workspaceRoot: "/tmp/provider-turn-start-project" } as never),
            }),
          ),
        ),
      ),
    ),
  );
});

it.each([
  { label: "directly in the scratch root", folder: "/tmp/t3-home/scratch/notes", recreated: true },
  {
    label: "in another project",
    folder: "/tmp/elsewhere/notes",
    workspaceRoot: "/tmp/elsewhere",
    recreated: false,
  },
])("recreates a pruned No project folder only $label", async (input) => {
  const makeDirectory = vi.fn(() => Effect.void);
  await Effect.gen(function* () {
    const { restore } = yield* ThreadWorktreeRestore;
    yield* restore({
      id: ThreadId.make("thread_scratch_restore"),
      projectId: ProjectId.make("project_scratch_restore"),
      worktreePath: input.folder,
      branch: null,
    });
  }).pipe(
    Effect.provide(
      layerThreadWorktreeRestore.pipe(
        Layer.provide(
          Layer.mergeAll(
            layerNoTaskFolders,
            Layer.succeed(FileSystem.FileSystem, {
              exists: () => Effect.succeed(false),
              realPath: (target: string) => Effect.succeed(target),
              makeDirectory,
            } as never),
            Path.layer,
            NodeCrypto.layer,
            Layer.mock(ServerConfig.ServerConfig)({
              baseDir: "/tmp/t3-home",
              worktreesDir: managedWorktreesDir,
            } as ServerConfig.ServerConfig["Service"]),
            ServerSettings.layerTest(),
            Layer.mock(GitWorkflow.GitWorkflowService)({}),
            Layer.mock(ProjectService.ProjectService)({
              getById: () =>
                Effect.succeedSome({
                  workspaceRoot: input.workspaceRoot ?? "/tmp/t3-home/scratch",
                } as never),
            }),
          ),
        ),
      ),
    ),
    Effect.runPromise,
  );
  expect(makeDirectory).toHaveBeenCalledTimes(input.recreated ? 1 : 0);
});

type CodexRouteReport = {
  readonly route: string;
  readonly credential?: { readonly key: string; readonly login?: string };
};

function makeLocalCommandHarness(input: {
  readonly prepareAccountPin?: (typeof ThreadAccountRouting.ThreadAccountRouting)["Service"]["prepareTurn"];
  readonly checkUsage?: (typeof ThreadUsage.ThreadUsageCheck)["Service"]["check"];
  readonly usageLimitSources?: (typeof DEFAULT_SERVER_SETTINGS)["usageLimitSources"];
  readonly staleSessionKept?: boolean;
  readonly refuseStartWithLimit?: string | null;
  /** What each opened Codex session reports for its runtime, in open order; a list is per read. */
  readonly codexRoutes?: ReadonlyArray<
    CodexRouteReport | ReadonlyArray<CodexRouteReport | undefined>
  >;
  readonly codexPaused?: () => boolean;
  readonly text: string;
  readonly manualContinuation?: boolean;
  readonly nativeResumeUnsupported?: boolean;
  readonly steeringRestart?: boolean;
  readonly nativeGoals?: boolean;
  readonly canForkWhileSourceRunning?: boolean;
  readonly exposesNativeTurnId?: boolean;
  readonly goalDriver?: "opencode" | "antigravity";
  readonly worktreePath?: string;
  readonly worktreesDir?: string;
  readonly workspaceRoot?: string;
  readonly gitWorkflow?: GitWorkflow.GitWorkflowService["Service"];
  readonly fileSystem?: FileSystem.FileSystem;
  readonly path?: Path.Path;
  readonly runSetup?: ProjectSetupScriptRunner.ProjectSetupScriptRunner["Service"]["runForThread"];
  readonly recreatedBeforeDispatch?: boolean;
  readonly previousNativeSession?: boolean;
  readonly previousMessages?: ReadonlyArray<string>;
  readonly createdBy?: "agent" | "system";
  readonly scheduledTaskId?: ScheduledTaskId;
  readonly logoutFailure?: string;
  readonly openFailure?: unknown;
  readonly ensureThreadFailure?: unknown;
  readonly historyReadFailureAfterFallback?: unknown;
  readonly resumeFailure?: ProviderAdapter.ProviderAdapterV2Error;
  readonly interruptOpen?: boolean;
  readonly interruptRunBeforeOpenFailure?: boolean;
  readonly writeFailure?: unknown;
  readonly failReadsAfterRunning?: boolean;
  readonly nativeTurn?: boolean;
  readonly newClaudeSession?: string;
  readonly recoveryClaudeSession?: string;
  readonly missingProviderSession?: boolean;
  readonly recoveryReadFailure?: string;
  readonly previousTurn?: {
    readonly runStatus: "failed" | "completed" | "interrupted";
    readonly turnStatus: "running" | "completed" | "interrupted";
    readonly differentThread?: boolean;
    readonly liveSession?: boolean;
    readonly interruptFailure?: boolean;
    readonly interruptCurrentRun?: boolean;
    /** Puts the running turn on an attempt a steering restart superseded. */
    readonly supersededTurn?: boolean;
  };
  /**
   * A side chat whose context targets this run, an earlier run that failed or was cancelled before
   * the provider, or an earlier run that delivered it. `nativeForkFrom` plans a native fork of the
   * parent. `switchedProvider` puts the earlier run and its context on another provider thread.
   */
  readonly sideChat?: {
    readonly contextRun: "current" | "failed" | "cancelled" | "delivered";
    readonly unsentResume?: boolean;
    readonly repeatedResume?: boolean;
    readonly acceptedResume?: boolean;
    readonly restartedResume?: boolean;
    readonly nativeForkFrom?: "idle" | "busy";
    readonly sourceBoundary?: "native" | "synthetic";
    readonly sourceRolledBack?: boolean;
    readonly switchedProvider?: boolean;
    readonly threadRuntimeMode?: OrchestrationV2ThreadProjection["thread"]["runtimeMode"];
  };
}) {
  const settledRuns: Array<string> = [];
  const now = DateTime.makeUnsafe("2026-09-04T12:00:00Z");
  const threadId = ThreadId.make("thread-native-account-command");
  const runId = RunId.make("run-native-account-command");
  const rootNodeId = NodeId.make("root-native-account-command");
  const attemptId = RunAttemptId.make("attempt-native-account-command");
  const providerThreadId = ProviderThreadId.make("new-provider-thread");
  const providerSessionId = ProviderSessionId.make("new-provider-session");
  const oldProviderThreadId = ProviderThreadId.make("existing-native-provider-thread");
  const oldInstanceId = ProviderInstanceId.make("antigravity-personal");
  const newInstanceId = ProviderInstanceId.make("codex-personal");
  const checkpointScopeId = CheckpointScopeId.make("scope-native-account-command");
  const messageId = MessageId.make("message-native-account-command");
  const run: OrchestrationV2ThreadProjection["runs"][number] = {
    ...(input.manualContinuation ? { manualContinuationOfRunId: RunId.make("stopped-run") } : {}),
    id: runId,
    threadId,
    ordinal: 2,
    providerInstanceId: newInstanceId,
    modelSelection: { instanceId: newInstanceId, model: "gpt-5.4" },
    providerThreadId,
    userMessageId: messageId,
    rootNodeId,
    activeAttemptId: attemptId,
    status: "starting",
    requestedAt: now,
    startedAt: null,
    completedAt: null,
    checkpointId: null,
    contextHandoffId: null,
  };
  const providerThread: OrchestrationV2ThreadProjection["providerThreads"][number] = {
    id: providerThreadId,
    driver: ProviderDriverKind.make(
      input.newClaudeSession !== undefined
        ? "claudeAgent"
        : input.nativeGoals === undefined
          ? "codex"
          : (input.goalDriver ?? "opencode"),
    ),
    providerInstanceId: newInstanceId,
    providerSessionId: input.missingProviderSession === true ? null : providerSessionId,
    appThreadId: threadId,
    ownerNodeId: null,
    nativeThreadRef: null,
    nativeConversationHeadRef: null,
    status: "not_loaded",
    firstRunOrdinal: 2,
    lastRunOrdinal: 2,
    handoffIds: [],
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
  };
  const message: OrchestrationV2ThreadProjection["messages"][number] = {
    id: messageId,
    threadId,
    runId,
    nodeId: rootNodeId,
    role: "user",
    text: input.text,
    attachments: [],
    streaming: false,
    createdBy: input.createdBy ?? "user",
    creationSource: input.createdBy === undefined ? "web" : "mcp",
    ...(input.scheduledTaskId === undefined ? {} : { scheduledTaskId: input.scheduledTaskId }),
    createdAt: now,
    updatedAt: now,
  };
  let projection: OrchestrationV2ThreadProjection = {
    thread: {
      id: threadId,
      activeProviderThreadId: providerThreadId,
      projectId: ProjectId.make("project-native-account-command"),
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: input.worktreePath === undefined ? null : "feature/restore",
      worktreePath: input.worktreePath ?? null,
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    } as OrchestrationV2ThreadProjection["thread"],
    runs: [
      ...(input.previousNativeSession
        ? [
            {
              ...run,
              id: RunId.make("previous-native-run"),
              ordinal: 1,
              status: "completed" as const,
              providerInstanceId: oldInstanceId,
              providerThreadId: oldProviderThreadId,
            },
          ]
        : []),
      run,
    ],
    attempts: [
      {
        id: attemptId,
        runId,
        rootNodeId,
        attemptOrdinal: 1,
        providerInstanceId: newInstanceId,
        providerThreadId,
        providerTurnId: null,
        reason: input.steeringRestart ? "steering_restart" : "initial",
        status: "pending",
        startedAt: null,
        completedAt: null,
      },
    ],
    nodes: [
      {
        id: rootNodeId,
        threadId,
        runId,
        parentNodeId: null,
        rootNodeId,
        kind: "root_turn",
        status: "pending",
        countsForRun: true,
        providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        runtimeRequestId: null,
        checkpointScopeId,
        startedAt: null,
        completedAt: null,
      },
    ],
    providerThreads: [
      ...(input.previousNativeSession
        ? [
            {
              ...providerThread,
              id: oldProviderThreadId,
              providerInstanceId: oldInstanceId,
              driver: ProviderDriverKind.make("antigravity"),
              lastRunOrdinal: 1,
              nativeThreadRef: {
                driver: ProviderDriverKind.make("antigravity"),
                nativeId: "existing-session",
                strength: "strong" as const,
              },
            },
          ]
        : []),
      providerThread,
    ],
    messages: [
      ...(input.previousMessages ?? []).map((text, index) => ({
        ...message,
        id: MessageId.make(`previous-message-${index}`),
        text,
      })),
      message,
    ],
    checkpointScopes: [
      {
        id: checkpointScopeId,
        threadId,
        runId,
        nodeId: rootNodeId,
        parentScopeId: null,
        providerThreadId,
        kind: "root_run",
        ordinalWithinParent: 0,
        advancesAppRunCount: true,
        cwd: "/tmp/native-account-command",
        createdAt: now,
      },
    ],
    providerSessions: [],
    providerTurns: [],
    contextHandoffs: [],
    contextTransfers: [],
    turnItems: [],
    visibleTurnItems: [],
    runtimeRequests: [],
    subagents: [],
    plans: [],
    checkpoints: [],
    updatedAt: now,
  };
  const parentThreadId = ThreadId.make("side-chat-parent");
  const parentRunId = RunId.make("side-chat-parent-run");
  const parentProviderThread = {
    ...providerThread,
    id: ProviderThreadId.make("side-chat-parent-provider-thread"),
    appThreadId: parentThreadId,
    nativeThreadRef: {
      driver: providerThread.driver,
      nativeId: "side-chat-parent-native",
      strength: "strong" as const,
    },
  };
  const parentProviderTurn = (ordinal: number, attemptRunId: RunId) => ({
    attempt: {
      ...projection.attempts[0]!,
      id: RunAttemptId.make(`side-chat-parent-attempt-${ordinal}`),
      runId: attemptRunId,
      providerThreadId: parentProviderThread.id,
      status: "completed" as const,
    },
    turn: {
      id: ProviderTurnId.make(`side-chat-parent-turn-${ordinal}`),
      providerThreadId: parentProviderThread.id,
      nodeId: rootNodeId,
      runAttemptId: RunAttemptId.make(`side-chat-parent-attempt-${ordinal}`),
      nativeTurnRef:
        ordinal === 1 && input.sideChat?.sourceBoundary === "synthetic"
          ? null
          : {
              driver: providerThread.driver,
              nativeId: `side-chat-parent-native-turn-${ordinal}`,
              strength: "strong" as const,
            },
      ordinal,
      status: "completed" as const,
      startedAt: now,
      completedAt: now,
    },
  });
  const parentRolledBackRunId = RunId.make("side-chat-parent-rolled-back-run");
  const parentTurns = [
    parentProviderTurn(1, parentRunId),
    parentProviderTurn(2, parentRolledBackRunId),
  ];
  const parentRecords = {
    ...projection,
    thread: { ...projection.thread, id: parentThreadId },
    runs: [
      {
        ...run,
        id: parentRunId,
        threadId: parentThreadId,
        ordinal: 1,
        providerThreadId: parentProviderThread.id,
        activeAttemptId: parentTurns[0]!.attempt.id,
        status:
          input.sideChat?.sourceRolledBack === true
            ? ("rolled_back" as const)
            : ("completed" as const),
        completedAt: now,
      },
      {
        ...run,
        id: parentRolledBackRunId,
        threadId: parentThreadId,
        ordinal: 2,
        providerThreadId: parentProviderThread.id,
        activeAttemptId: parentTurns[1]!.attempt.id,
        status: "rolled_back" as const,
        completedAt: now,
      },
      ...(input.sideChat?.nativeForkFrom === "busy"
        ? [
            {
              ...run,
              id: RunId.make("side-chat-parent-busy-run"),
              threadId: parentThreadId,
              ordinal: 3,
              providerThreadId: parentProviderThread.id,
              status: "running" as const,
            },
          ]
        : []),
    ],
    providerThreads: [parentProviderThread],
    attempts: parentTurns.map(({ attempt }) => attempt),
    providerTurns: parentTurns.map(({ turn }) => turn),
    turnItems: [],
  };
  if (input.sideChat !== undefined) {
    const earlierRunId = RunId.make("side-chat-earlier-run");
    projection = {
      ...projection,
      thread: {
        ...projection.thread,
        runtimeMode: input.sideChat.threadRuntimeMode ?? "full-access",
        lineage: {
          parentThreadId,
          relationshipToParent: "fork",
          rootThreadId: parentThreadId,
          sideChat: true,
        },
      },
      runs:
        input.sideChat.contextRun === "current"
          ? projection.runs
          : [
              {
                ...run,
                id: earlierRunId,
                ordinal: 1,
                userMessageId: MessageId.make("side-chat-earlier-message"),
                activeAttemptId: RunAttemptId.make("side-chat-earlier-attempt"),
                ...(input.sideChat.switchedProvider
                  ? { providerThreadId: oldProviderThreadId }
                  : {}),
                status:
                  input.sideChat.contextRun === "delivered"
                    ? "completed"
                    : input.sideChat.contextRun,
                completedAt: now,
              },
              run,
            ],
      contextTransfers:
        input.sideChat.nativeForkFrom === undefined
          ? []
          : [
              {
                id: ContextTransferId.make("side-chat-fork"),
                type: "fork",
                sourceThreadId: parentThreadId,
                targetThreadId: threadId,
                sourcePoint: { threadId: parentThreadId, runId: parentRunId },
                basePoint: null,
                sourceProviderInstanceId: newInstanceId,
                targetProviderInstanceId: newInstanceId,
                targetRunId: runId,
                status: "pending",
                resolution: null,
                createdBy: "user",
                error: null,
                createdAt: now,
                updatedAt: now,
                consumedAt: null,
              },
            ],
      contextHandoffs: [
        {
          id: ContextHandoffId.make("side-chat-context"),
          transferId: ContextTransferId.make("side-chat-fork"),
          threadId,
          targetRunId: input.sideChat.contextRun === "current" ? runId : earlierRunId,
          fromProviderThreadIds: [],
          toProviderThreadId: input.sideChat.switchedProvider
            ? oldProviderThreadId
            : providerThreadId,
          coveredRunOrdinals: { from: 1, to: 1 },
          strategy: "manual_context",
          status: "ready",
          summaryMessageId: null,
          summaryText: "SIDE_CHAT_CONTEXT",
          createdByProviderInstanceId: null,
          createdAt: now,
          updatedAt: now,
          ...(input.sideChat.contextRun === "delivered"
            ? {
                delivery: {
                  nativeThreadId: "side-chat-native",
                  status: "inline" as const,
                  itemIds: [],
                },
              }
            : {}),
        },
      ],
    };
  }
  if (input.sideChat?.unsentResume) {
    const originalMessageId = MessageId.make("original-unsent-message");
    projection = {
      ...projection,
      runs: [
        {
          ...run,
          id: RunId.make("stopped-run"),
          manualContinuationOfRunId: undefined,
          userMessageId: originalMessageId,
          status: "interrupted",
          ordinal: 1,
        },
        ...projection.runs,
      ],
      messages: [
        { ...message, id: originalMessageId, text: "Original request" },
        ...projection.messages,
      ],
    };
  }
  if (input.sideChat?.repeatedResume) {
    const retry = RunId.make("stopped-resume");
    projection = {
      ...projection,
      runs: projection.runs
        .map((r) => (r.id === runId ? { ...r, manualContinuationOfRunId: retry } : r))
        .concat({
          ...run,
          id: retry,
          manualContinuationOfRunId: RunId.make("stopped-run"),
          status: "interrupted",
        }),
    };
  }
  if (input.sideChat?.acceptedResume) {
    const acceptedId = RunAttemptId.make("accepted-original");
    projection = {
      ...projection,
      attempts: [
        ...projection.attempts,
        {
          ...projection.attempts[0]!,
          id: acceptedId,
          runId: RunId.make("stopped-run"),
          providerThreadId: oldProviderThreadId,
          status: "interrupted",
        },
        ...(input.sideChat.restartedResume
          ? [
              {
                ...projection.attempts[0]!,
                id: RunAttemptId.make("unaccepted-replacement"),
                runId: RunId.make("stopped-run"),
                attemptOrdinal: 2,
                reason: "steering_restart" as const,
                status: "interrupted" as const,
              },
            ]
          : []),
      ],
      providerTurns: [
        ...projection.providerTurns,
        {
          id: ProviderTurnId.make("accepted-original-turn"),
          runAttemptId: acceptedId,
          providerThreadId: oldProviderThreadId,
          nodeId: rootNodeId,
          ordinal: 1,
          nativeTurnRef: null,
          status: "interrupted",
          startedAt: now,
          completedAt: now,
        },
      ],
    };
  }
  if ("historyReadFailureAfterFallback" in input || "resumeFailure" in input) {
    const nativeThreadRef = {
      driver: providerThread.driver,
      nativeId: "native-resume-thread",
      strength: "strong" as const,
    };
    projection = {
      ...projection,
      providerThreads: projection.providerThreads.map((candidate) =>
        candidate.id === providerThreadId ? { ...candidate, nativeThreadRef } : candidate,
      ),
    };
  }
  const previousTurnId = ProviderTurnId.make("previous-provider-turn");
  if (input.previousTurn !== undefined) {
    const previousRunId = RunId.make("previous-failed-run");
    const previousAttemptId = RunAttemptId.make("previous-failed-attempt");
    const steeredAttemptId = RunAttemptId.make("previous-steered-attempt");
    const previousProviderThreadId = input.previousTurn.differentThread
      ? oldProviderThreadId
      : providerThreadId;
    projection = {
      ...projection,
      attempts: [
        {
          id: previousAttemptId,
          runId: previousRunId,
          attemptOrdinal: 1,
          rootNodeId: NodeId.make("previous-root"),
          providerInstanceId: newInstanceId,
          providerThreadId: previousProviderThreadId,
          providerTurnId: null,
          reason: "initial",
          status: input.previousTurn.supersededTurn === true ? "superseded" : "interrupted",
          startedAt: now,
          completedAt: now,
        },
        ...(input.previousTurn.supersededTurn === true
          ? [
              {
                id: steeredAttemptId,
                runId: previousRunId,
                attemptOrdinal: 2,
                rootNodeId: NodeId.make("previous-steered-root"),
                providerInstanceId: newInstanceId,
                providerThreadId: previousProviderThreadId,
                providerTurnId: null,
                reason: "steering_restart" as const,
                status: "interrupted" as const,
                startedAt: null,
                completedAt: now,
              },
            ]
          : []),
        ...projection.attempts,
      ],
      runs: [
        {
          ...run,
          id: previousRunId,
          ordinal: 1,
          status: input.previousTurn.runStatus,
          rootNodeId:
            input.previousTurn.supersededTurn === true
              ? NodeId.make("previous-steered-root")
              : NodeId.make("previous-root"),
          activeAttemptId:
            input.previousTurn.supersededTurn === true ? steeredAttemptId : previousAttemptId,
          providerThreadId: previousProviderThreadId,
          completedAt: now,
        },
        run,
      ],
      providerThreads: [
        {
          ...providerThread,
          nativeThreadRef: {
            driver: providerThread.driver,
            nativeId: "existing-native-conversation",
            strength: "strong",
          },
        },
      ],
      providerTurns: [
        // The steered attempt reached the provider once; only the earlier attempt's
        // turn is still running when the run was interrupted.
        ...(input.previousTurn.supersededTurn === true
          ? [
              {
                id: ProviderTurnId.make("previous-steered-turn"),
                providerThreadId: previousProviderThreadId,
                nodeId: NodeId.make("previous-steered-root"),
                runAttemptId: steeredAttemptId,
                ordinal: 0,
                nativeTurnRef: null,
                status: "interrupted" as const,
                startedAt: now,
                completedAt: now,
              },
            ]
          : []),
        {
          id: previousTurnId,
          providerThreadId: previousProviderThreadId,
          nodeId: NodeId.make("previous-root"),
          runAttemptId: previousAttemptId,
          ordinal: 1,
          nativeTurnRef: null,
          status: input.previousTurn.turnStatus,
          startedAt: now,
          completedAt: input.previousTurn.turnStatus === "running" ? null : now,
        },
      ],
    };
  }
  let providerBusy =
    (input.previousTurn?.runStatus === "failed" ||
      input.previousTurn?.runStatus === "interrupted") &&
    input.previousTurn.turnStatus === "running" &&
    !input.previousTurn.differentThread &&
    input.previousTurn.liveSession !== false;
  const interruptTurn = vi.fn((request: ProviderAdapter.ProviderAdapterV2InterruptInput) =>
    Effect.gen(function* () {
      expect(request.providerTurnId).toBe(previousTurnId);
      expect(request.providerThread.id).toBe(providerThreadId);
      if (input.previousTurn?.interruptFailure) {
        return yield* new ProviderAdapter.ProviderAdapterInterruptError({
          driver: providerThread.driver,
          providerThreadId,
          providerTurnId: request.providerTurnId,
          cause: "provider interrupt failed",
        });
      }
      providerBusy = false;
      if (input.previousTurn?.interruptCurrentRun) interruptRun();
    }),
  );
  const events: Array<OrchestrationV2DomainEvent> = [];
  const interruptRun = () => {
    projection = {
      ...projection,
      runs: projection.runs.map((candidate) =>
        candidate.id === runId
          ? { ...candidate, status: "interrupted", completedAt: now }
          : candidate,
      ),
    };
  };
  const ensureThread = vi.fn(() =>
    Effect.sync(() => {
      if (input.interruptRunBeforeOpenFailure === true) interruptRun();
    }).pipe(
      Effect.andThen(
        Effect.fail(
          new ProviderAdapter.ProviderAdapterEventStreamError({
            driver: providerThread.driver,
            providerSessionId,
            cause: input.ensureThreadFailure,
          }),
        ),
      ),
    ),
  );
  const fallbackEnsureThread = vi.fn(() => Effect.succeed(providerThread));
  const providerSession = {
    id: providerSessionId,
    driver: providerThread.driver,
    providerInstanceId: newInstanceId,
    status: "ready",
    cwd: "/tmp/native-account-command",
    model: null,
    capabilities: {
      ...CodexProviderCapabilitiesV2,
      threads: {
        ...CodexProviderCapabilitiesV2.threads,
        canForkWhileSourceRunning:
          input.canForkWhileSourceRunning ??
          CodexProviderCapabilitiesV2.threads.canForkWhileSourceRunning,
      },
      turns: {
        ...CodexProviderCapabilitiesV2.turns,
        exposesNativeTurnId:
          input.exposesNativeTurnId ?? CodexProviderCapabilitiesV2.turns.exposesNativeTurnId,
        ...(input.nativeGoals === undefined ? {} : { supportsNativeGoals: input.nativeGoals }),
      },
    },
    createdAt: now,
    updatedAt: now,
    lastError: null,
  };
  const resumeFallbackSession = {
    driver: providerThread.driver,
    providerSession,
    resumeThread: () =>
      Effect.fail(
        input.resumeFailure ??
          new ProviderAdapter.ProviderAdapterEventStreamError({
            driver: providerThread.driver,
            providerSessionId,
            cause: "native thread is gone",
          }),
      ),
    ensureThread: fallbackEnsureThread,
  };
  const startTurn = vi.fn((_turn: ProviderAdapter.ProviderAdapterV2TurnInput) => Effect.void);
  const sideChatThread = {
    ...providerThread,
    nativeThreadRef: {
      driver: providerThread.driver,
      nativeId: "side-chat-native",
      strength: "strong" as const,
    },
  };
  const forkThread = vi.fn<ProviderAdapter.ProviderAdapterV2SessionRuntime["forkThread"]>(() =>
    Effect.succeed(sideChatThread),
  );
  const sideChatSession = {
    driver: providerThread.driver,
    providerSession,
    ensureThread: () => Effect.succeed(sideChatThread),
    resumeThread: () => Effect.succeed(sideChatThread),
    forkThread,
    startTurn,
    resumeTurn: input.nativeResumeUnsupported
      ? undefined
      : (input: ProviderAdapter.ProviderAdapterV2ResumeTurnInput) =>
          startTurn(ProviderAdapter.resumeTurnInput(input)),
  };
  let lastOpened: unknown;
  const open = vi.fn(() =>
    input.sideChat !== undefined
      ? Effect.succeed(sideChatSession as never)
      : input.interruptOpen === true
        ? Effect.interrupt
        : "historyReadFailureAfterFallback" in input || "resumeFailure" in input
          ? Effect.succeed(resumeFallbackSession as never)
          : "ensureThreadFailure" in input
            ? Effect.succeed({ driver: providerThread.driver, ensureThread } as never)
            : "openFailure" in input
              ? Effect.sync(() => {
                  if (input.interruptRunBeforeOpenFailure === true) interruptRun();
                }).pipe(
                  Effect.andThen(
                    Effect.fail(
                      new ProviderSessionManager.ProviderSessionOpenError({
                        instanceId: newInstanceId,
                        providerSessionId,
                        cause: input.openFailure,
                      }),
                    ),
                  ),
                )
              : input.failReadsAfterRunning === true ||
                  input.nativeTurn === true ||
                  input.previousTurn !== undefined
                ? Effect.sync(
                    () =>
                      (lastOpened = {
                        driver: providerThread.driver,
                        providerSession,
                        ensureThread: ({
                          forceNewNativeThread,
                        }: ProviderAdapter.ProviderAdapterV2EnsureThreadInput) =>
                          Effect.succeed(
                            input.newClaudeSession === undefined
                              ? providerThread
                              : {
                                  ...providerThread,
                                  nativeThreadRef: {
                                    driver: providerThread.driver,
                                    nativeId:
                                      (forceNewNativeThread
                                        ? input.recoveryClaudeSession
                                        : undefined) ?? input.newClaudeSession,
                                    strength: "strong",
                                  },
                                },
                          ),
                        resumeThread: () => Effect.succeed(projection.providerThreads[0]),
                        startTurn,
                        ...(input.codexRoutes === undefined
                          ? {}
                          : {
                              codexRoute: (() => {
                                const reported = input.codexRoutes[open.mock.calls.length - 1];
                                const reads = Array.isArray(reported) ? [...reported] : [reported];
                                return () =>
                                  Effect.sync(() => (reads.length > 1 ? reads.shift() : reads[0]));
                              })(),
                            }),
                      }) as never,
                  )
                : Effect.die("A local command must not open a native session."),
  );
  const releaseUnlessBusy = vi.fn(() => Effect.succeed(true));
  const startRootRun = vi.fn<
    (
      turn: RunExecutionService.RunExecutionServiceV2StartRootRunInput,
    ) => Effect.Effect<void, RunExecutionService.RunExecutionServiceV2Error>
  >((turn) =>
    input.sideChat !== undefined
      ? (turn.resume
          ? turn.session.resumeTurn!({ ...turn, messageId: turn.message.messageId } as never)
          : turn.session.startTurn(turn as never)
        ).pipe(Effect.orDie)
      : input.nativeTurn === true
        ? Effect.suspend(() => turn.beforeCodexSubmission?.() ?? Effect.void).pipe(
            // Codex refusing turn/start with a usage limit before accepting it.
            Effect.andThen(
              Effect.suspend(() =>
                input.refuseStartWithLimit === undefined
                  ? Effect.void
                  : (turn.parkCodexSubmission?.({ resetAt: input.refuseStartWithLimit }) ??
                    Effect.void),
              ),
            ),
            Effect.andThen(
              Effect.suspend(() =>
                turn.session.startTurn({
                  appThread: turn.appThread,
                  threadId,
                  runId: turn.run.id,
                  runOrdinal: turn.run.ordinal,
                  providerTurnOrdinal: turn.run.ordinal,
                  attemptId: turn.attemptId,
                  rootNodeId: turn.rootNode.id,
                  providerThread: turn.providerThread,
                  message: {
                    messageId,
                    text: input.text,
                    attachments: [],
                    createdBy: "user",
                    creationSource: "web",
                  },
                  modelSelection: turn.run.modelSelection,
                  runtimePolicy: {
                    cwd: "/tmp/native-account-command",
                    runtimeMode: "full-access",
                    interactionMode: "default",
                  },
                }),
              ),
            ),
            Effect.mapError(
              (cause) =>
                new RunExecutionService.RunExecutionStartError({
                  commandId: turn.commandId,
                  runId: turn.run.id,
                  cause,
                }),
            ),
          )
        : input.failReadsAfterRunning === true || input.previousTurn !== undefined
          ? Effect.suspend(() =>
              providerBusy
                ? Effect.die("The previous provider turn is still running.")
                : Effect.void,
            )
          : Effect.die("A local command must not start a native turn."),
  );
  const failReadIfRunning = Effect.suspend(() =>
    input.failReadsAfterRunning === true &&
    projection.runs.find((candidate) => candidate.id === runId)?.status === "running"
      ? Effect.fail(
          new ProjectionStore.ProjectionStoreReadError({ threadId, cause: "database unavailable" }),
        )
      : Effect.void,
  );
  const tryHandlePromptCommand = vi.fn(() =>
    input.logoutFailure === undefined
      ? Effect.succeed(true)
      : Effect.fail(
          new ProviderSetupError({
            instanceId: oldInstanceId,
            operation: "logout",
            detail: input.logoutFailure,
          }),
        ),
  );
  const writeIfRunCurrent = vi.fn<EventSink.EventSinkV2["Service"]["writeIfRunCurrent"]>(
    ({
      events: incoming,
      activeAttemptId,
      expectedStatus,
      expectedCodexHoldToken,
      expectedCodexCreditGrant,
    }) =>
      "writeFailure" in input
        ? Effect.fail(
            new EventSink.EventSinkWriteError({
              eventCount: incoming.length,
              cause: input.writeFailure,
            }),
          )
        : Effect.sync(() => {
            const current = projection.runs.find((candidate) => candidate.id === runId);
            const committed =
              current !== undefined &&
              current.activeAttemptId === activeAttemptId &&
              current.status === expectedStatus &&
              (expectedCodexHoldToken === undefined ||
                (current.codexUsageHold?.token ?? null) === expectedCodexHoldToken) &&
              (expectedCodexCreditGrant === undefined ||
                (current.allowCodexCredits === true) === expectedCodexCreditGrant);
            if (committed) {
              for (const event of incoming) {
                expect(isDomainEvent(event)).toBe(true);
                events.push(event);
                projection = ProjectionStore.applyToProjection(projection, event);
              }
            }
            return { committed, storedEvents: [] };
          }),
  );
  const resolveRuntimePolicy = vi.fn(
    ({ thread }: Parameters<RuntimePolicy.RuntimePolicyV2Shape["resolve"]>[0]) =>
      Effect.succeed({
        cwd: thread.worktreePath ?? "/tmp/native-account-command",
        runtimeMode: thread.runtimeMode,
      } as never),
  );
  const updateWorktreeSubmodules = vi.fn<
    GitWorkflow.GitWorkflowService["Service"]["updateWorktreeSubmodules"]
  >(() => Effect.void);
  const createWorktree = vi.fn<GitWorkflow.GitWorkflowService["Service"]["createWorktree"]>(() =>
    Effect.succeed({} as never),
  );
  const getThreadRecords = vi.fn<ProjectionStore.ProjectionStoreV2Shape["getThreadRecords"]>((id) =>
    Effect.succeed(id === parentThreadId ? parentRecords : projection),
  );
  const prepareProviderHandoff = vi.fn<
    ContextHandoffService.ContextHandoffServiceV2["Service"]["prepareProviderHandoff"]
  >((handoff) =>
    input.sideChat?.nativeForkFrom === undefined
      ? Effect.die("history read must fail first")
      : Effect.succeed({
          ...handoff,
          id: ContextHandoffId.make("side-chat-fork-context"),
          createdByProviderInstanceId: handoff.toProviderInstanceId,
          status: "ready",
          summaryMessageId: null,
          summaryText: "PARENT_HISTORY",
          updatedAt: handoff.createdAt,
        }),
  );
  const getTurnStartContext = vi.fn(() =>
    Effect.succeed({
      ...projection,
      routableSubagents: (projection.subagents ?? [])
        .filter(
          (subagent) => subagent.origin === "provider_native" && subagent.status === "completed",
        )
        .map(({ childThreadId, providerThreadId }) => ({
          childThreadId,
          providerThreadId,
        })),
      hasConversation: projection.messages.some(
        (m) =>
          m.role === "user" &&
          (m.text.trim().toLowerCase() !== "/compact" || m.attachments.length > 0),
      ),
    }),
  );
  const getInheritedBackgroundTurnItems = vi.fn<
    ProjectionStore.ProjectionStoreV2Shape["getInheritedBackgroundTurnItems"]
  >((params) =>
    input.recoveryReadFailure !== undefined
      ? Effect.fail(
          new ProjectionStore.ProjectionStoreReadError({
            threadId,
            cause: input.recoveryReadFailure,
          }),
        )
      : Effect.as(
          failReadIfRunning,
          RunExecutionService.selectInheritedBackgroundTurnItems({
            threadId: params.threadId,
            currentProviderThreadId: params.currentProviderThreadId,
            currentRunOrdinal: params.currentRunOrdinal,
            runs: projection.runs,
            turnItems: projection.turnItems,
          }),
        ),
  );
  const getThread = vi.fn<ProjectionStore.ProjectionStoreV2Shape["getThread"]>(() =>
    Effect.as(failReadIfRunning, projection.thread),
  );
  const getRun = vi.fn<ProjectionStore.ProjectionStoreV2Shape["getRun"]>((_threadId, id) =>
    Effect.as(
      failReadIfRunning,
      projection.runs.find((candidate) => candidate.id === id),
    ),
  );
  const recreatedBeforeDispatch = { pending: input.recreatedBeforeDispatch === true };
  const markSetupPending = vi.fn(() => Effect.void);
  const setupDone = vi.fn<ThreadWorktreeRestore["Service"]["setupDone"]>(() => Effect.void);
  const layer = ProviderTurnStart.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        ThreadCommandExecutor.layer,
        Layer.mock(ContextHandoffService.ContextHandoffServiceV2)({
          prepareProviderHandoff,
        }),
        Layer.mock(EventSink.EventSinkV2)({
          writeIfRunCurrent,
          write: ({ events: incoming }) =>
            Effect.sync(() => {
              for (const event of incoming) {
                events.push(event);
                projection = ProjectionStore.applyToProjection(projection, event);
              }
              return [];
            }),
        }),
        IdAllocator.layer,
        Layer.mock(TurnItemPositionStore.TurnItemPositionStoreV2)({}),
        Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({
          runForThread: input.runSetup ?? (() => Effect.succeed({ status: "no-script" })),
        }),
        Layer.mock(ThreadWorktreeRestore)({
          markSetupPending,
          setupDone,
          runSetupOnce: (_worktreePath, setup) => setup,
          pendingSetup: () =>
            Effect.sync(() => {
              if (!recreatedBeforeDispatch.pending || input.worktreePath === undefined) return;
              recreatedBeforeDispatch.pending = false;
              return {
                project: {
                  workspaceRoot: input.workspaceRoot ?? "/tmp/native-account-project",
                } as never,
                worktreePath: input.worktreePath,
              };
            }),
        }),
        layerWorktreeLocation(
          input.worktreesDir,
          input.path,
          input.codexPaused,
          input.usageLimitSources,
        ),
        ...(input.prepareAccountPin === undefined
          ? []
          : [
              Layer.mock(ThreadAccountRouting.ThreadAccountRouting)({
                prepareTurn: input.prepareAccountPin,
              }),
            ]),
        layerNoTaskFolders,
        input.fileSystem === undefined
          ? FileSystem.layerNoop({ exists: () => Effect.succeed(true) })
          : Layer.succeed(FileSystem.FileSystem, input.fileSystem),
        input.gitWorkflow === undefined
          ? Layer.mock(GitWorkflow.GitWorkflowService)({
              pruneWorktrees: () => Effect.void,
              listLocalBranchNames: () => Effect.succeed(["feature/restore"]),
              createWorktree,
              updateWorktreeSubmodules,
            })
          : Layer.succeed(GitWorkflow.GitWorkflowService, input.gitWorkflow),
        Layer.mock(ProjectService.ProjectService)({
          getById: () =>
            Effect.succeedSome({
              workspaceRoot: input.workspaceRoot ?? "/tmp/native-account-project",
            } as never),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getForkSourceRunIds: () => Effect.succeed(parentRecords.runs.map((run) => run.id)),
          getThreadRecords,
          getTurnStartContext,
          getTurnItem: () => Effect.succeed(null),
          getInheritedBackgroundTurnItems,
          getThread,
          getRun,
          getTurnStartHistory: () =>
            input.sideChat !== undefined || input.previousTurn !== undefined
              ? Effect.succeed([])
              : Effect.fail(
                  new ProjectionStore.ProjectionStoreReadError({
                    threadId,
                    cause: input.historyReadFailureAfterFallback,
                  }),
                ),
        }),
        Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({
          open,
          otherWorkingThreads: () => Effect.succeed([]),
          releaseUnlessBusy,
          get: () =>
            Effect.succeed(
              // Another thread's turn kept the stale runtime live.
              input.staleSessionKept === true
                ? Option.some(lastOpened as ProviderAdapter.ProviderAdapterV2SessionRuntime)
                : input.previousTurn?.liveSession === false
                  ? Option.none()
                  : Option.some({
                      driver: providerThread.driver,
                      providerSessionId,
                      interruptTurn,
                    } as unknown as ProviderAdapter.ProviderAdapterV2SessionRuntime),
            ),
        }),
        Layer.mock(ProviderAuthService.ProviderAuthService)({ tryHandlePromptCommand }),
        Layer.mock(RunExecutionService.RunExecutionServiceV2)({
          startRootRun,
          forkBaseline: () => Effect.succeed(Effect.void),
        }),
        Layer.succeed(ProviderUsageAnalytics.ProviderTurnAnalytics, {
          runStarted: () => Effect.void,
          turnCompleted: () => Effect.void,
          runSettled: (report) => Effect.sync(() => void settledRuns.push(report.status)),
        }),
        Layer.mock(RuntimePolicy.RuntimePolicyV2)({
          resolve: resolveRuntimePolicy,
        }),
        ...(input.checkUsage === undefined
          ? []
          : [
              Layer.succeed(ThreadUsage.ThreadUsageCheck, {
                refreshCodexCreditPolicies: Effect.void,
                changes: Stream.never,
                check: input.checkUsage,
              }),
            ]),
      ),
    ),
  );
  return {
    layer,
    interruptRun,
    settledRuns,
    getThreadRecords,
    getTurnStartContext,
    getInheritedBackgroundTurnItems,
    getThread,
    getRun,
    setProjection: (next: OrchestrationV2ThreadProjection) => {
      projection = next;
    },
    resolveRuntimePolicy,
    createWorktree,
    updateWorktreeSubmodules,
    markSetupPending,
    setupDone,
    open,
    releaseUnlessBusy,
    fallbackEnsureThread,
    writeIfRunCurrent,
    startRootRun,
    startTurn,
    forkThread,
    prepareProviderHandoff,
    interruptTurn,
    tryHandlePromptCommand,
    events,
    oldInstanceId,
    newInstanceId,
    attemptId,
    projection: () => projection,
    updateProjection: (
      update: (current: OrchestrationV2ThreadProjection) => OrchestrationV2ThreadProjection,
    ) => {
      projection = update(projection);
    },
    start: Effect.gen(function* () {
      yield* (yield* ProviderTurnStart.ProviderTurnStartServiceV2).start({ threadId, runId });
    }).pipe(Effect.provide(layer)),
    startWithRetry: Effect.gen(function* () {
      yield* (yield* ProviderTurnStart.ProviderTurnStartServiceV2).start({
        threadId,
        runId,
        willRetry: true,
      });
    }).pipe(Effect.provide(layer)),
  };
}

effectIt.effect(
  "holds the original Codex start across failed reads and executes it once when quota returns",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-12-02T12:00:00Z"));
      const resetAt = "2026-12-03T12:00:00.000Z";
      let exhausted = true;
      let usageUnavailable = false;
      const harness = makeLocalCommandHarness({
        text: "Continue after the reset.",
        nativeTurn: true,
        checkUsage: () =>
          Effect.sync(() =>
            usageUnavailable
              ? { status: "unknown" }
              : exhausted
                ? {
                    status: "limited",
                    resetAt,
                    // Holds carry their route; a failed read can't release one before its reset.
                    context: {
                      instanceId: ProviderInstanceId.make("codex"),
                      model: "gpt-5",
                      route: "native" as const,
                      funding: "plan-only" as const,
                      generation: "first",
                      credentialEpoch: "epoch",
                    },
                  }
                : { status: "available" },
          ),
      });
      harness.updateProjection((projection) => ({
        ...projection,
        thread: { ...projection.thread, planUsageOnly: true },
      }));
      const original = harness.projection().runs[0]!;
      yield* harness.start;
      const held = harness.projection().runs[0]!;
      const hold = held.codexUsageHold;
      expect(held.id).toBe(original.id);
      expect(hold).toMatchObject({ reason: "usage-limit", resetAt });
      expect(harness.startRootRun).not.toHaveBeenCalled();
      expect(harness.writeIfRunCurrent.mock.calls.at(-1)?.[0].effects?.[0]?.request).toMatchObject({
        type: "provider-turn.admit",
        runId: original.id,
        codexHoldToken: hold?.token,
      });

      usageUnavailable = true;
      yield* TestClock.setTime(Date.parse(resetAt) - 1);
      const replay = { threadId: held.threadId, runId: held.id, codexHoldToken: hold!.token };
      const delayed = yield* ProviderTurnStart.ProviderTurnStartServiceV2.pipe(
        Effect.flatMap((service) => service.start(replay)),
        Effect.provide(harness.layer),
      );
      expect(delayed).toMatchObject({ availableAt: expect.anything() });
      expect(harness.projection().runs[0]?.codexUsageHold?.token).toBe(hold!.token);
      expect(harness.startRootRun).not.toHaveBeenCalled();

      yield* TestClock.setTime(Date.parse(resetAt));
      usageUnavailable = false;
      exhausted = false;
      yield* harness.start;
      expect(harness.startRootRun).not.toHaveBeenCalled();
      expect(hold).toBeDefined();
      const write = harness.writeIfRunCurrent.getMockImplementation()!;
      let failedRunningWrite = false;
      harness.writeIfRunCurrent.mockImplementation((writeInput) => {
        if (
          !failedRunningWrite &&
          writeInput.events.some(
            (event) => event.type === "run.updated" && event.payload.status === "running",
          )
        ) {
          failedRunningWrite = true;
          return Effect.fail(
            new EventSink.EventSinkWriteError({
              eventCount: writeInput.events.length,
              cause: "transient write failure",
            }),
          );
        }
        return write(writeInput);
      });
      yield* Effect.gen(function* () {
        const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;
        const input = { threadId: held.threadId, runId: held.id, codexHoldToken: hold!.token };
        yield* Effect.flip(service.start({ ...input, willRetry: true }));
        expect(harness.projection().runs[0]?.codexUsageHold?.token).toBe(hold!.token);
        expect(harness.startRootRun).not.toHaveBeenCalled();
        yield* service.start(input);
        yield* service.start(input);
      }).pipe(Effect.provide(harness.layer));
      expect(harness.startRootRun).toHaveBeenCalledTimes(1);
      expect(harness.projection().runs[0]?.id).toBe(original.id);
      expect(harness.projection().runs[0]?.codexUsageHold).toBeNull();
    }),
);

effectIt.effect.each([
  { name: "reopens a cached session on another login", reports: ["a", "b"], opens: 2, started: 1 },
  {
    name: "fails visibly when the fresh runtime still differs",
    reports: ["a", "a"],
    opens: 2,
    started: 0,
  },
  { name: "starts on a session that matches", reports: ["b"], opens: 1, started: 1 },
  {
    name: "fails without reopening while another thread still uses the runtime",
    reports: ["a"],
    opens: 1,
    started: 0,
    kept: true,
  },
  {
    name: "rereads a busy runtime once after an unreadable route",
    reports: [[null, "b"]],
    opens: 1,
    started: 1,
    kept: true,
  },
] as ReadonlyArray<{
  readonly name: string;
  readonly reports: ReadonlyArray<string | ReadonlyArray<string | null>>;
  readonly opens: number;
  readonly started: number;
  readonly kept?: boolean;
}>)("checks the selected Codex session's login before starting: $name", (scenario) =>
  Effect.gen(function* () {
    // Admission checked login B; a cached runtime from before a re-login can still spend login A.
    const route = codexRouteKey({});
    const harness = makeLocalCommandHarness({
      text: "Start on the admitted login.",
      nativeTurn: true,
      ...(scenario.kept ? { staleSessionKept: true } : {}),
      codexRoutes: scenario.reports.map((reads) =>
        (typeof reads === "string" ? [reads] : reads).map((login) =>
          login === null
            ? undefined
            : { route, credential: { key: "/home/codex", login: `${login}@example.test` } },
        ),
      ),
      checkUsage: () =>
        Effect.succeed({
          status: "available",
          config: {},
          route: "native",
          nativeRoute: true,
          credential: { key: "/home/codex", login: "b@example.test" },
        }),
    });
    yield* Effect.exit(harness.start);
    expect(harness.open).toHaveBeenCalledTimes(scenario.opens);
    const firstMatches = [scenario.reports[0]].flat().includes("b");
    expect(harness.releaseUnlessBusy).toHaveBeenCalledTimes(firstMatches ? 0 : 1);
    expect(harness.startRootRun).toHaveBeenCalledTimes(scenario.started);
    if (scenario.started === 0) {
      expect(harness.projection().runs[0]?.status).toBe("failed");
    }
  }),
);

effectIt.effect("shows a refused stall pin on the thread without dispatching the turn", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "Continue on my waiting account.",
      nativeTurn: true,
      newClaudeSession: "native-waiting-account",
      prepareAccountPin: ({ appThread }) =>
        Effect.fail(new ThreadAccountRouting.RouterStallPinError({ threadId: appThread.id })),
    });
    yield* harness.start;
    expect(harness.startRootRun).not.toHaveBeenCalled();
    expect(harness.projection().runs.at(-1)).toMatchObject({ status: "failed", startedAt: null });
    expect(harness.projection().turnItems).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          type: "error",
          failure: expect.objectContaining({
            code: "RouterStallPinError",
            message: expect.stringContaining("could not confirm the waiting account pin"),
          }),
        }),
      ]),
    );
  }),
);

effectIt.effect("does not publish or dispatch a replacement session when its stall pin fails", () =>
  Effect.gen(function* () {
    const prepareAccountPin = vi.fn<
      NonNullable<Parameters<typeof makeLocalCommandHarness>[0]["prepareAccountPin"]>
    >(({ appThread, stallOnly }) =>
      stallOnly
        ? Effect.fail(new ThreadAccountRouting.RouterStallPinError({ threadId: appThread.id }))
        : Effect.succeed(false),
    );
    const harness = makeLocalCommandHarness({
      text: "Continue.",
      nativeTurn: true,
      newClaudeSession: "original-waiting-account",
      recoveryClaudeSession: "replacement-waiting-account",
      prepareAccountPin,
    });
    harness.startRootRun.mockImplementationOnce((turn) =>
      Effect.gen(function* () {
        const result = yield* turn.recoverLostNativeSession!(
          { ...turn, threadId: turn.run.threadId, runId: turn.run.id } as never,
          new ProviderAdapter.ProviderAdapterTurnStartError({
            driver: turn.providerThread.driver,
            threadId: turn.run.threadId,
            providerThreadId: turn.providerThread.id,
            runId: turn.run.id,
            cause: new AcpTransportError({ cause: "lost session" }),
          }),
        ).pipe(Effect.result);
        expect(result).toMatchObject({
          _tag: "Failure",
          failure: { refusedBeforePrompt: true, cause: { _tag: "RouterStallPinError" } },
        });
      }),
    );
    yield* harness.start;
    expect(prepareAccountPin).toHaveBeenCalledWith(
      expect.objectContaining({
        stallOnly: true,
        providerThread: expect.objectContaining({
          nativeThreadRef: expect.objectContaining({ nativeId: "replacement-waiting-account" }),
        }),
      }),
    );
    expect(harness.startTurn).not.toHaveBeenCalled();
    expect(
      harness.events
        .filter((event) => event.type === "provider-thread.updated")
        .map((event) => event.payload.nativeThreadRef?.nativeId),
    ).not.toContain("replacement-waiting-account");
  }),
);

effectIt.effect(
  "rechecks a parked gateway refusal at its evidence deadline and keeps the default retry held",
  () =>
    Effect.gen(function* () {
      const now = Date.parse("2026-12-02T12:00:00Z");
      const resetAt = "2026-12-03T12:00:00.000Z";
      yield* TestClock.setTime(now);
      const sourceId = UsageLimitSourceId.make("hub");
      const context = {
        instanceId: ProviderInstanceId.make("codex"),
        model: "gpt-5",
        route: "hub" as const,
        funding: "plan-only" as const,
        generation: "unverified",
        sourceId,
        sourceIdentity: "identity-a",
      };
      const harness = makeLocalCommandHarness({
        text: "Start before the router refuses.",
        nativeTurn: true,
        refuseStartWithLimit: resetAt,
        usageLimitSources: {
          [sourceId]: {
            kind: "cliproxy",
            enabled: true,
            url: "https://fixture.test",
            managementKey: "",
          },
        },
        checkUsage: () => Effect.succeed({ status: "unknown", route: "hub", context }),
      });
      harness.updateProjection((projection) => ({
        ...projection,
        thread: { ...projection.thread, planUsageOnly: true, codexQuotaWait: "until-reset" },
      }));
      const execute = harness.startRootRun.getMockImplementation()!;
      harness.startRootRun.mockImplementation((turn) =>
        execute(turn).pipe(
          Effect.catchIf(
            () => turn.isCodexSubmissionHeld?.() === true,
            () => Effect.void,
          ),
        ),
      );
      yield* harness.start;
      const held = harness.projection().runs[0]!;
      const deadline = DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS);
      expect(held.codexUsageHold).toMatchObject({
        reason: "usage-limit",
        admissionContext: context,
        resetAt,
        evidenceExpiresAt: DateTime.formatIso(deadline),
      });
      harness.updateProjection((projection) => ({
        ...projection,
        thread: { ...projection.thread, codexQuotaWait: "default" },
      }));
      const start = ProviderTurnStart.ProviderTurnStartServiceV2.use((service) =>
        service.start({
          threadId: held.threadId,
          runId: held.id,
          codexHoldToken: held.codexUsageHold!.token,
        }),
      ).pipe(Effect.provide(harness.layer));
      yield* TestClock.adjust("5 minutes");
      expect(yield* start).toMatchObject({ availableAt: deadline });
      expect(harness.startRootRun).toHaveBeenCalledTimes(1);
      yield* TestClock.setTime(DateTime.toEpochMillis(deadline));
      const nextDeadline = DateTime.makeUnsafe(now + 2 * CODEX_USAGE_RECHECK_MS);
      expect(yield* start).toMatchObject({ availableAt: nextDeadline });
      expect(harness.startRootRun).toHaveBeenCalledTimes(2);
      expect(harness.startTurn).not.toHaveBeenCalled();
      expect(harness.projection().runs[0]?.codexUsageHold).toMatchObject({
        token: held.codexUsageHold!.token,
        resetAt,
        evidenceExpiresAt: DateTime.formatIso(nextDeadline),
      });
    }),
);

// Regression: a held default-policy run failed for good when its wake read a new limit without
// a near reset, because "already holding" was tied to the stored evidence being reused.
effectIt.effect("keeps a held default run held on a new reset-less limit at its deadline", () =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    const first = DateTime.formatIso(DateTime.makeUnsafe(now + 30 * 60_000));
    yield* TestClock.setTime(now);
    const context = {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5",
      route: "native" as const,
      funding: "plan-only" as const,
      generation: "first",
    };
    let wake = false;
    const harness = makeLocalCommandHarness({
      text: "Wait for quota.",
      nativeTurn: true,
      checkUsage: () =>
        Effect.sync(() =>
          wake
            ? {
                status: "limited",
                resetAt: null,
                evidenceExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(now + 45 * 60_000)),
                context,
              }
            : { status: "limited", resetAt: first, evidenceExpiresAt: first, context },
        ),
    });
    harness.updateProjection((projection) => ({
      ...projection,
      thread: { ...projection.thread, planUsageOnly: true, codexQuotaWait: "default" },
    }));
    yield* harness.start;
    const held = harness.projection().runs[0]!;
    expect(held.codexUsageHold).toMatchObject({ reason: "usage-limit", resetAt: first });
    wake = true;
    yield* TestClock.setTime(Date.parse(first));
    yield* ProviderTurnStart.ProviderTurnStartServiceV2.pipe(
      Effect.flatMap((service) =>
        service.start({
          threadId: held.threadId,
          runId: held.id,
          codexHoldToken: held.codexUsageHold!.token,
        }),
      ),
      Effect.provide(harness.layer),
    );
    expect(harness.projection().runs[0]?.status).toBe("starting");
    expect(harness.projection().runs[0]?.codexUsageHold).toMatchObject({ resetAt: null });
    expect(harness.startRootRun).not.toHaveBeenCalled();
  }),
);

effectIt.effect.each([
  { name: "reported deadline", saved: "2026-12-03T12:00:00.000Z" },
  { name: "malformed evidence deadline", saved: "invalid" },
  { name: "no deadline", saved: null },
])("rechecks a restored legacy hub refusal with $name", ({ saved }) =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    const resetAt = "2026-12-03T12:00:00.000Z";
    yield* TestClock.setTime(now);
    const sourceId = UsageLimitSourceId.make("hub");
    const context = {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5",
      route: "hub" as const,
      sourceId,
      funding: "plan-only" as const,
      generation: "unverified",
    };
    const harness = makeLocalCommandHarness({
      text: "Wait on the router.",
      nativeTurn: true,
      usageLimitSources: {
        [sourceId]: {
          kind: "cliproxy",
          enabled: true,
          url: "https://fixture.test",
          managementKey: "",
        },
      },
      checkUsage: () => Effect.succeed({ status: "unknown", route: "hub", context }),
    });
    harness.updateProjection((projection) => ({
      ...projection,
      thread: { ...projection.thread, planUsageOnly: true },
      runs: projection.runs.map((run) => ({
        ...run,
        codexUsageHold: {
          token: EventId.make("legacy-hold"),
          reason: "usage-limit",
          resetAt: saved === null ? null : resetAt,
          ...(saved === null ? {} : { evidenceExpiresAt: saved }),
          admissionContext: context,
        },
      })),
    }));
    const held = harness.projection().runs[0]!;
    const input = { threadId: held.threadId, runId: held.id, codexHoldToken: "legacy-hold" };
    const start = ProviderTurnStart.ProviderTurnStartServiceV2.use((service) =>
      service.start(input),
    );
    const expiry = DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS);
    yield* Effect.gen(function* () {
      if (saved === null) {
        yield* start;
        expect(harness.startRootRun).toHaveBeenCalledTimes(1);
        expect(harness.projection().runs[0]?.codexUsageHold).toBeNull();
        return;
      }
      expect(yield* start).toMatchObject({ availableAt: expiry });
      expect(harness.projection().runs[0]?.codexUsageHold).toMatchObject({
        resetAt,
        evidenceExpiresAt: DateTime.formatIso(expiry),
      });
      yield* TestClock.adjust("5 minutes");
      expect(yield* start).toMatchObject({ availableAt: expiry });
      expect(harness.startRootRun).not.toHaveBeenCalled();
      yield* TestClock.setTime(DateTime.toEpochMillis(expiry));
      yield* start;
      expect(harness.startRootRun).toHaveBeenCalledTimes(1);
    }).pipe(Effect.provide(harness.layer));
  }),
);

effectIt.effect("releases a plan-only hold when its windowless backend flag expires", () =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    const expiry = DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS);
    const evidenceExpiresAt = DateTime.formatIso(expiry);
    yield* TestClock.setTime(now);
    let unavailable = false;
    const harness = makeLocalCommandHarness({
      text: "Continue when the backend flag expires.",
      nativeTurn: true,
      checkUsage: () =>
        Effect.sync(() =>
          unavailable
            ? { status: "unknown" }
            : {
                status: "limited",
                resetAt: null,
                evidenceExpiresAt,
                context: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5",
                  route: "native" as const,
                  funding: "plan-only" as const,
                  generation: "first",
                },
              },
        ),
    });
    harness.updateProjection((projection) => ({
      ...projection,
      thread: { ...projection.thread, planUsageOnly: true, codexQuotaWait: "until-reset" },
    }));
    yield* harness.start;
    const held = harness.projection().runs[0]!;
    const hold = held.codexUsageHold!;
    expect(hold).toMatchObject({ reason: "usage-limit", resetAt: null, evidenceExpiresAt });

    const replay = { threadId: held.threadId, runId: held.id, codexHoldToken: hold.token };
    const startHeld = ProviderTurnStart.ProviderTurnStartServiceV2.pipe(
      Effect.flatMap((service) => service.start(replay)),
      Effect.provide(harness.layer),
    );
    unavailable = true;
    yield* TestClock.setTime(DateTime.toEpochMillis(expiry) - 1);
    expect(yield* startHeld).toMatchObject({ availableAt: expiry });
    expect(harness.projection().runs[0]?.codexUsageHold).toEqual(hold);
    expect(harness.startRootRun).not.toHaveBeenCalled();

    yield* TestClock.setTime(DateTime.toEpochMillis(expiry));
    yield* startHeld;
    expect(harness.startRootRun).toHaveBeenCalledTimes(1);
    expect(harness.projection().runs[0]?.codexUsageHold).toBeNull();
  }),
);

effectIt.effect.each([false, true])(
  "restores the persisted Codex deadline across an outage (credential replaced: %s)",
  (replaced) =>
    Effect.gen(function* () {
      const now = Date.parse("2026-12-02T12:00:00Z");
      const until = DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS);
      const at = DateTime.formatIso(until);
      yield* TestClock.setTime(now);
      let unavailable = false;
      const stable = {
        instanceId: ProviderInstanceId.make("codex"),
        model: "gpt-5",
        route: "native",
        funding: "plan-only",
        generation: "first",
        credentialEpoch: "epoch",
      } as const;
      const harness = makeLocalCommandHarness({
        text: "Resume at the evidence deadline.",
        nativeTurn: true,
        checkUsage: () =>
          Effect.sync(() =>
            unavailable
              ? {
                  status: "unknown",
                  context: replaced ? { ...stable, generation: "replacement" } : stable,
                  // A verified login is the broker's proof the credential was replaced.
                  identityVerified: replaced,
                }
              : { status: "limited", resetAt: at, evidenceExpiresAt: at, context: stable },
          ),
      });
      harness.updateProjection((projection) => ({
        ...projection,
        thread: { ...projection.thread, planUsageOnly: true, codexQuotaWait: "until-reset" },
      }));
      yield* harness.start;
      const held = harness.projection().runs[0]!;
      const hold = held.codexUsageHold!;
      expect(hold).toMatchObject({ admissionContext: stable, evidenceExpiresAt: at });
      expect(harness.writeIfRunCurrent.mock.calls.at(-1)?.[0].effects?.[0]?.availableAt).toEqual(
        until,
      );
      unavailable = true;
      const replay = ProviderTurnStart.ProviderTurnStartServiceV2.pipe(
        Effect.flatMap((service) =>
          service.start({ threadId: held.threadId, runId: held.id, codexHoldToken: hold.token }),
        ),
        Effect.provide(harness.layer),
      );
      yield* TestClock.setTime(DateTime.toEpochMillis(until) - 1);
      yield* replay;
      expect(harness.startRootRun).toHaveBeenCalledTimes(replaced ? 1 : 0);
      if (!replaced) expect(harness.projection().runs[0]?.codexUsageHold).toEqual(hold);
      yield* TestClock.setTime(DateTime.toEpochMillis(until));
      yield* replay;
      expect(harness.startRootRun).toHaveBeenCalledTimes(1);
    }),
);

effectIt.effect("parks a waking native hold and stores a new credential at the same deadline", () =>
  Effect.gen(function* () {
    const now = DateTime.makeUnsafe("2026-12-02T12:00:00Z");
    yield* TestClock.setTime(DateTime.toEpochMillis(now));
    const at = DateTime.formatIso(DateTime.add(now, { minutes: 15 }));
    let generation = "first";
    const refreshes: boolean[] = [];
    const harness = makeLocalCommandHarness({
      text: "Continue after the limit.",
      nativeTurn: true,
      checkUsage: ({ refresh }) =>
        Effect.sync(() => {
          refreshes.push(refresh === true);
          return {
            status: "limited",
            resetAt: at,
            evidenceExpiresAt: at,
            context: {
              instanceId: ProviderInstanceId.make("codex"),
              model: "gpt-5",
              route: "native",
              funding: "plan-only",
              generation,
            },
          };
        }),
    });
    harness.updateProjection((projection) => ({
      ...projection,
      thread: { ...projection.thread, planUsageOnly: true, codexQuotaWait: "until-reset" },
    }));
    yield* harness.start;
    const held = harness.projection().runs[0]!;
    generation = "replacement";
    const delayed = yield* ProviderTurnStart.ProviderTurnStartServiceV2.pipe(
      Effect.flatMap((service) =>
        service.start({
          threadId: held.threadId,
          runId: held.id,
          codexHoldToken: held.codexUsageHold!.token,
          codexWakeRevision: 3,
        }),
      ),
      Effect.provide(harness.layer),
    );
    expect({
      refreshes,
      delay: delayed,
      generation: harness.projection().runs[0]?.codexUsageHold?.admissionContext?.generation,
    }).toMatchObject({
      refreshes: [true, false],
      delay: { availableAt: DateTime.makeUnsafe(at) },
      generation: "replacement",
    });
  }),
);

effectIt.effect("holds a Codex run when paused during provider setup", () =>
  Effect.gen(function* () {
    let paused = false;
    const harness = makeLocalCommandHarness({
      text: "Start when resumed.",
      nativeTurn: true,
      codexPaused: () => paused,
    });
    harness.startRootRun.mockImplementationOnce((input) =>
      Effect.sync(() => {
        paused = true;
      }).pipe(
        Effect.andThen(input.beforeCodexSubmission!),
        Effect.flip,
        Effect.tap(() => Effect.sync(() => expect(harness.startTurn).not.toHaveBeenCalled())),
        Effect.orDie,
        Effect.asVoid,
      ),
    );
    yield* harness.start;
    const run = harness.projection().runs[0]!;
    expect(run.status).toBe("starting");
    expect(run.codexUsageHold?.reason).toBe("paused");
    paused = false;
    yield* ProviderTurnStart.ProviderTurnStartServiceV2.pipe(
      Effect.flatMap((service) =>
        service.start({
          threadId: run.threadId,
          runId: run.id,
          codexHoldToken: run.codexUsageHold!.token,
        }),
      ),
      Effect.provide(harness.layer),
    );
    expect(harness.startTurn).toHaveBeenCalledTimes(1);
  }),
);

effectIt.effect(
  "restores the same Codex hold when pause lands during the submission marker commit",
  () =>
    Effect.gen(function* () {
      let paused = true;
      const harness = makeLocalCommandHarness({
        text: "Send once after resume.",
        nativeTurn: true,
        codexPaused: () => paused,
      });
      yield* harness.start;
      const run = harness.projection().runs[0]!;
      const token = run.codexUsageHold!.token;
      const replay = { threadId: run.threadId, runId: run.id, codexHoldToken: token };
      const start = ProviderTurnStart.ProviderTurnStartServiceV2.use((service) =>
        service.start(replay),
      ).pipe(Effect.provide(harness.layer));
      const marker = yield* Deferred.make<void>();
      const releaseMarker = yield* Deferred.make<void>();
      const write = harness.writeIfRunCurrent.getMockImplementation()!;
      let gated = false;
      harness.writeIfRunCurrent.mockImplementation((input) => {
        if (
          gated ||
          !input.events.some(
            (event) =>
              event.type === "run.updated" && event.payload.codexSubmissionAttemptId !== undefined,
          )
        )
          return write(input);
        gated = true;
        return Deferred.succeed(marker, undefined).pipe(
          Effect.andThen(Deferred.await(releaseMarker)),
          Effect.andThen(write(input)),
        );
      });
      const launch = harness.startRootRun.getMockImplementation()!;
      harness.startRootRun.mockImplementationOnce((input) =>
        launch(input).pipe(
          Effect.catch((cause) =>
            harness.projection().runs[0]?.codexUsageHold?.reason === "paused"
              ? Effect.void
              : Effect.fail(cause),
          ),
        ),
      );

      paused = false;
      const starting = yield* start.pipe(Effect.forkChild);
      yield* Deferred.await(marker);
      paused = true;
      yield* Deferred.succeed(releaseMarker, undefined);
      const deferred = yield* Fiber.join(starting);
      expect(deferred).toMatchObject({ availableAt: expect.anything() });
      expect(harness.projection().runs[0]).toMatchObject({
        status: "starting",
        codexUsageHold: { token, reason: "paused" },
      });
      expect(harness.projection().runs[0]?.codexSubmissionAttemptId).toBeUndefined();
      expect(harness.writeIfRunCurrent.mock.calls.at(-1)?.[0].effects).toEqual([]);
      expect(harness.startTurn).not.toHaveBeenCalled();
      yield* start;
      expect(harness.startTurn).not.toHaveBeenCalled();
      paused = false;
      yield* start;
      expect(harness.startTurn).toHaveBeenCalledTimes(1);
    }),
);

effectIt.effect(
  "reclaims an admitted Codex start after process loss during prompt preparation",
  () =>
    Effect.gen(function* () {
      let paused = true;
      const harness = makeLocalCommandHarness({
        text: "Send this once.",
        nativeTurn: true,
        codexPaused: () => paused,
      });
      yield* harness.start;
      const held = harness.projection().runs[0]!;
      const replay = {
        threadId: held.threadId,
        runId: held.id,
        codexHoldToken: held.codexUsageHold!.token,
      };
      const start = ProviderTurnStart.ProviderTurnStartServiceV2.pipe(
        Effect.flatMap((service) => service.start(replay)),
        Effect.provide(harness.layer),
      );
      paused = false;
      const preparing = yield* Deferred.make<void>();
      harness.startRootRun.mockImplementationOnce(() =>
        Deferred.succeed(preparing, undefined).pipe(Effect.andThen(Effect.never)),
      );
      const process = yield* start.pipe(Effect.forkChild);
      yield* Deferred.await(preparing);
      expect(harness.projection().runs[0]).toMatchObject({
        status: "running",
        codexUsageHold: { token: replay.codexHoldToken },
      });
      yield* Fiber.interrupt(process);
      expect(harness.startTurn).not.toHaveBeenCalled();

      yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService.use((service) =>
        service.reconcile("startup"),
      ).pipe(
        Effect.provide(
          ProviderRuntimeRecovery.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                ServerSettings.layerTest(),
                IdAllocator.layer,
                Layer.mock(ProjectionStore.ProjectionStoreV2)({
                  getRecoveryThreadIds: () => Effect.succeed([held.threadId]),
                  getRuntimeRecoveryProjection: () => Effect.sync(harness.projection),
                }),
                Layer.mock(EventSink.EventSinkV2)({
                  retireReportSteersAfterProcessLoss: Effect.succeed(0),
                  commitCommand: ({ events }) =>
                    Effect.sync(() => {
                      harness.updateProjection((projection) =>
                        events.reduce(ProjectionStore.applyToProjection, projection),
                      );
                      return { committed: true, cancelledEffectCount: 0 } as never;
                    }),
                }),
                Layer.mock(EffectOutbox.EffectOutboxV2)({
                  reconcileAfterProcessLoss: Effect.succeed({ requeued: 1, cancelled: 0 }),
                }),
                Layer.mock(EffectWorker.OrchestrationEffectWorkerV2)({
                  runRecoveryOnce: Effect.succeed(false),
                }),
              ),
            ),
          ),
        ),
      );
      expect(harness.projection().runs[0]).toMatchObject({
        status: "starting",
        codexUsageHold: { token: replay.codexHoldToken },
      });
      yield* start;
      yield* start;
      expect(harness.startTurn).toHaveBeenCalledTimes(1);
    }),
);

effectIt.effect.each([false, true])(
  "explicit thinking recovery preserves native history when resume fails: %s",
  (resumeFails) =>
    Effect.gen(function* () {
      const harness = makeLocalCommandHarness({
        text: "Do the work once.",
        nativeTurn: true,
        ...(resumeFails ? { historyReadFailureAfterFallback: "must not read history" } : {}),
      });
      harness.updateProjection((projection) => ({
        ...projection,
        attempts: projection.attempts.map((attempt) => ({ ...attempt, recovery: "drop_thinking" })),
        providerThreads: projection.providerThreads.map((thread) => ({
          ...thread,
          nativeThreadRef: {
            driver: thread.driver,
            nativeId: "existing-session",
            strength: "strong",
          },
        })),
      }));
      const savedMessages = harness.projection().messages;
      yield* harness.start;
      expect(harness.projection().messages).toEqual(savedMessages);
      if (resumeFails) {
        expect(harness.startRootRun).not.toHaveBeenCalled();
        expect(harness.projection().runs.at(-1)?.status).toBe("failed");
        expect(harness.projection().providerThreads.at(-1)?.nativeThreadRef?.nativeId).toBe(
          "existing-session",
        );
      } else {
        expect(harness.startRootRun).toHaveBeenCalledWith(
          expect.objectContaining({
            attempt: expect.objectContaining({ recovery: "drop_thinking" }),
            message: expect.objectContaining({
              text: "Continue from where you stopped.",
              attachments: [],
            }),
            providerThread: expect.objectContaining({
              nativeThreadRef: expect.objectContaining({ nativeId: "existing-session" }),
            }),
          }),
        );
      }
    }),
);

function layerStartEffectWorker(
  harness: ReturnType<typeof makeLocalCommandHarness>,
  control: Partial<ProviderTurnControlService.ProviderTurnControlServiceV2["Service"]> = {},
) {
  const executor = EffectWorker.layerExecutor.pipe(
    Layer.provide(
      Layer.mergeAll(
        harness.layer,
        Layer.mock(EventSink.EventSinkV2)({}),
        Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({}),
        Layer.mock(ProviderTurnControlService.ProviderTurnControlServiceV2)(control),
        Layer.mock(RunFinalizationService.RunFinalizationService)({}),
        Layer.mock(CheckpointRollbackService.CheckpointRollbackServiceV2)({}),
        Layer.mock(RuntimeRequestService.RuntimeRequestServiceV2)({}),
        Layer.mock(ThreadTitleRegenerationService.ThreadTitleRegenerationService)({}),
        Layer.mock(ThreadManagementService.ThreadManagementService)({}),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({}),
        Layer.mock(ProjectionMaintenance.ProjectionMaintenanceV2)({}),
        ServerSettings.layerTest(),
      ),
    ),
  );
  return EffectWorker.layerWithOptions({ maxAttempts: 2 }).pipe(
    Layer.provideMerge(
      Layer.merge(executor, EffectOutbox.layer.pipe(Layer.provide(SqlitePersistence.layerMemory))),
    ),
  );
}

const enqueueStart = (
  projection: OrchestrationV2ThreadProjection,
  request?: EffectOutbox.OrchestrationEffectRequestV2,
) =>
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const run = projection.runs.at(-1)!;
    yield* outbox.enqueue([
      {
        id: "effect:failed-start",
        commandId: CommandId.make("command:failed-start"),
        threadId: run.threadId,
        request: request ?? { type: "provider-turn.start", runId: run.id },
      },
    ]);
    return { storedEffect: outbox.get("effect:failed-start").pipe(Effect.map(Option.getOrThrow)) };
  });

it("does not inherit a cache TTL across native sessions that reuse the provider thread ID", () => {
  const projection = makeLocalCommandHarness({ text: "Continue" }).projection();
  const providerThread = projection.providerThreads[0]!;
  const attempt = { ...projection.attempts[0]!, nativeThreadId: "previous-native" };
  const history = {
    attempts: [attempt],
    providerTurns: [
      {
        id: ProviderTurnId.make("previous-native-turn"),
        providerThreadId: providerThread.id,
        nodeId: attempt.rootNodeId,
        runAttemptId: attempt.id,
        nativeTurnRef: null,
        ordinal: 1,
        status: "completed" as const,
        startedAt: projection.updatedAt,
        completedAt: projection.updatedAt,
        tokenUsage: {
          usedTokens: 100,
          updatedAt: DateTime.formatIso(projection.updatedAt),
          promptCacheTtlMs: 300_000,
        },
      },
    ],
  };
  const previous = {
    ...providerThread,
    nativeThreadRef: {
      driver: providerThread.driver,
      nativeId: "previous-native",
      strength: "strong" as const,
    },
  };
  const replacement = {
    ...previous,
    nativeThreadRef: { ...previous.nativeThreadRef, nativeId: "replacement-native" },
  };

  expect(ProviderTurnStart.previousNativePromptCacheTtl(history, previous)).toBe(300_000);
  expect(ProviderTurnStart.previousNativePromptCacheTtl(history, replacement)).toBeUndefined();
});

effectIt.effect(
  "settles an exhausted start effect without claiming an external turn stopped",
  () => {
    const harness = makeLocalCommandHarness({ text: "Continue", missingProviderSession: true });
    const projection = harness.projection();
    const previousAttempt = {
      ...projection.attempts[0]!,
      id: RunAttemptId.make("superseded-attempt"),
      rootNodeId: NodeId.make("superseded-root"),
      status: "superseded" as const,
    };
    const externalTurn = {
      id: ProviderTurnId.make("still-running-provider-turn"),
      providerThreadId: projection.providerThreads[0]!.id,
      nodeId: previousAttempt.rootNodeId,
      runAttemptId: previousAttempt.id,
      nativeTurnRef: null,
      ordinal: 1,
      status: "running" as const,
      startedAt: projection.updatedAt,
      completedAt: null,
    };
    harness.setProjection({
      ...projection,
      attempts: [
        previousAttempt,
        { ...projection.attempts[0]!, attemptOrdinal: 2, reason: "steering_restart" },
      ],
      providerTurns: [externalTurn],
    });

    return Effect.gen(function* () {
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const { storedEffect } = yield* enqueueStart(harness.projection());
      expect(yield* worker.drain()).toBe(1);
      expect(yield* storedEffect).toMatchObject({ status: "pending", attemptCount: 1 });
      expect(harness.projection().runs.at(-1)?.status).toBe("starting");
      expect(harness.events).toEqual([]);

      yield* TestClock.adjust("100 millis");
      expect(yield* worker.drain()).toBe(1);
      expect(yield* storedEffect).toMatchObject({ status: "succeeded", attemptCount: 2 });
      expect(harness.projection().runs.at(-1)).toMatchObject({ status: "failed", startedAt: null });
      expect(harness.projection().attempts.at(-1)).toMatchObject({
        status: "failed",
        startedAt: null,
      });
      expect(harness.projection().nodes[0]).toMatchObject({ status: "failed", startedAt: null });
      expect(harness.projection().turnItems).toMatchObject([
        {
          type: "error",
          status: "failed",
          title: "Turn failed to start",
          failure: {
            class: "unknown",
            message:
              "T3 Code could not start this turn. Send the message again; if it keeps failing, check the server logs.",
          },
        },
      ]);
      expect(harness.open).not.toHaveBeenCalled();
      expect(harness.startRootRun).not.toHaveBeenCalled();
      expect(harness.projection().providerTurns).toEqual([externalTurn]);
    }).pipe(Effect.provide(layerStartEffectWorker(harness)));
  },
);

effectIt.effect(
  "recovers the local or newest pushed thread tip, else the current branch, remote default, or detached HEAD",
  () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const gitWorkflow = yield* GitWorkflow.GitWorkflowService;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      const root = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-recreate-repo-" });
      const workspaceRoot = path.join(root, "project");
      const originRoot = path.join(root, "origin.git");
      const publishRoot = path.join(root, "publish.git");
      const worktreesDir = path.join(root, "worktrees");
      const worktreePath = path.join(worktreesDir, "project", "restore");
      yield* fileSystem.makeDirectory(workspaceRoot);
      const git = (cwd: string, args: ReadonlyArray<string>) =>
        driver
          .execute({ operation: "test.worktreeRecovery", cwd, args })
          .pipe(Effect.map((result) => result.stdout.trim()));
      const branchConfig = (key: string) =>
        git(workspaceRoot, ["config", "--get", `branch.feature/restore.${key}`]).pipe(
          Effect.orElseSucceed(() => ""),
        );
      yield* git(root, ["init", "--bare", "-b", "main", originRoot]);
      yield* git(workspaceRoot, ["init", "-b", "main"]);
      yield* git(workspaceRoot, ["config", "user.name", "Test"]);
      yield* git(workspaceRoot, ["config", "user.email", "test@example.com"]);
      yield* git(workspaceRoot, ["commit", "--allow-empty", "-m", "base"]);
      const baseTip = yield* git(workspaceRoot, ["rev-parse", "HEAD"]);
      yield* git(workspaceRoot, ["remote", "add", "origin", originRoot]);
      yield* git(workspaceRoot, ["push", "origin", "main"]);
      yield* git(workspaceRoot, ["remote", "set-head", "origin", "main"]);
      yield* git(workspaceRoot, ["worktree", "add", "-b", "feature/restore", worktreePath]);
      yield* fileSystem.writeFileString(path.join(worktreePath, "thread.txt"), "thread work");
      yield* git(worktreePath, ["add", "."]);
      yield* git(worktreePath, ["commit", "-m", "thread tip"]);
      const threadTip = yield* git(worktreePath, ["rev-parse", "HEAD"]);
      const newerTip = yield* git(workspaceRoot, [
        "commit-tree",
        `${threadTip}^{tree}`,
        "-p",
        threadTip,
        "-m",
        "newer thread tip",
      ]);
      yield* git(workspaceRoot, ["switch", "-c", "project-current"]);
      yield* fileSystem.writeFileString(
        path.join(workspaceRoot, "project.txt"),
        "new project code",
      );
      yield* git(workspaceRoot, ["add", "."]);
      yield* git(workspaceRoot, ["commit", "-m", "project tip"]);
      const projectTip = yield* git(workspaceRoot, ["rev-parse", "HEAD"]);
      expect(projectTip).not.toBe(threadTip);
      // Tags must neither hide the thread branch nor select a different recovery tip.
      yield* git(workspaceRoot, ["tag", "feature/restore", projectTip]);
      yield* git(workspaceRoot, ["tag", "project-current", threadTip]);
      yield* git(workspaceRoot, ["tag", "origin/feature/restore", threadTip]);

      const expectedTips = {
        retained: { tip: threadTip, file: "thread.txt", upstream: null, base: "" },
        // A failed removal can leave the folder behind with only dependencies inside.
        leftover: { tip: threadTip, file: "thread.txt", upstream: null, base: "" },
        deleted: { tip: projectTip, file: "project.txt", upstream: null, base: "project-current" },
        "pushed-push-remote": {
          tip: threadTip,
          file: "thread.txt",
          upstream: "refs/remotes/publish/feature/restore",
          base: "",
        },
        // Deleting the branch also deletes its pushRemote override.
        "pushed-branch-push-remote": {
          tip: threadTip,
          file: "thread.txt",
          upstream: "refs/remotes/publish/feature/restore",
          base: "",
        },
        "pushed-newer-primary": {
          tip: newerTip,
          file: "thread.txt",
          upstream: "refs/remotes/origin/feature/restore",
          base: "",
        },
        pushed: {
          tip: threadTip,
          file: "thread.txt",
          upstream: "refs/remotes/origin/feature/restore",
          base: "",
        },
        "pushed-detached": {
          tip: threadTip,
          file: "thread.txt",
          upstream: "refs/remotes/origin/feature/restore",
          base: "",
        },
        "pushed-sole-remote": {
          tip: threadTip,
          file: "thread.txt",
          upstream: "refs/remotes/upstream/feature/restore",
          base: "",
        },
        detached: { tip: baseTip, file: null, upstream: null, base: "main" },
        "detached-no-remote": { tip: projectTip, file: "project.txt", upstream: null, base: "" },
      } as const;
      // Reuse the workflow across turns so recovery cannot select a cached project branch.
      for (const scenario of Object.keys(expectedTips) as Array<keyof typeof expectedTips>) {
        const expected = expectedTips[scenario];
        if (scenario === "pushed-push-remote") {
          yield* git(root, ["init", "--bare", "-b", "main", publishRoot]);
          yield* git(workspaceRoot, ["remote", "add", "publish", publishRoot]);
          yield* git(workspaceRoot, ["config", "remote.pushDefault", "publish"]);
          yield* git(workspaceRoot, ["push", "publish", `${threadTip}:refs/heads/feature/restore`]);
          yield* git(workspaceRoot, ["push", "origin", `${baseTip}:refs/heads/feature/restore`]);
          yield* git(workspaceRoot, ["fetch", "--all"]);
        }
        if (scenario === "pushed-branch-push-remote") {
          yield* git(workspaceRoot, ["config", "--unset", "remote.pushDefault"]);
          yield* git(workspaceRoot, ["config", "branch.feature/restore.pushRemote", "publish"]);
        }
        if (scenario === "pushed-newer-primary") {
          yield* git(workspaceRoot, ["config", "remote.pushDefault", "publish"]);
          yield* git(workspaceRoot, ["push", "origin", `${newerTip}:refs/heads/feature/restore`]);
          yield* git(workspaceRoot, ["fetch", "origin"]);
        }
        if (scenario === "pushed") {
          yield* git(workspaceRoot, ["config", "--unset", "remote.pushDefault"]);
          yield* git(workspaceRoot, ["remote", "remove", "publish"]);
          yield* git(workspaceRoot, ["push", "origin", `+${threadTip}:refs/heads/feature/restore`]);
          yield* git(workspaceRoot, ["fetch", "origin"]);
        }
        if (scenario === "pushed-detached") {
          yield* git(workspaceRoot, ["switch", "--detach"]);
          expect(yield* git(workspaceRoot, ["branch", "--show-current"])).toBe("");
        }
        if (scenario === "pushed-sole-remote") {
          yield* git(workspaceRoot, ["remote", "rename", "origin", "upstream"]);
        }
        if (scenario === "detached") {
          yield* git(workspaceRoot, ["remote", "rename", "upstream", "origin"]);
          yield* git(workspaceRoot, ["push", "origin", "--delete", "feature/restore"]);
        }
        if (scenario === "detached-no-remote") {
          yield* git(workspaceRoot, ["remote", "remove", "origin"]);
        }
        yield* fileSystem.remove(worktreePath, { recursive: true });
        if (scenario === "leftover") {
          yield* fileSystem.makeDirectory(path.join(worktreePath, "node_modules"), {
            recursive: true,
          });
        }
        if (scenario !== "retained" && scenario !== "leftover") {
          yield* git(workspaceRoot, ["worktree", "prune"]);
          yield* git(workspaceRoot, ["branch", "-D", "feature/restore"]);
        }
        const harness = makeLocalCommandHarness({
          text: "Continue",
          workspaceRoot,
          worktreePath,
          worktreesDir,
          fileSystem,
          path,
          gitWorkflow,
          failReadsAfterRunning: true,
        });
        const open = harness.open.getMockImplementation()!;
        harness.open.mockImplementation(() =>
          Effect.gen(function* () {
            expect(yield* git(worktreePath, ["branch", "--show-current"])).toBe("feature/restore");
            expect(yield* git(worktreePath, ["rev-parse", "HEAD"])).toBe(expected.tip);
            for (const file of ["thread.txt", "project.txt"]) {
              expect(yield* fileSystem.exists(path.join(worktreePath, file))).toBe(
                file === expected.file,
              );
            }
            expect(yield* branchConfig("merge")).toBe(
              expected.upstream === null ? "" : "refs/heads/feature/restore",
            );
            if (expected.upstream !== null) {
              expect(
                yield* git(worktreePath, ["rev-parse", "--symbolic-full-name", "@{upstream}"]),
              ).toBe(expected.upstream);
            }
            expect(yield* branchConfig("t3-merge-base")).toBe(expected.base);
            return yield* open();
          }).pipe(Effect.orDie),
        );

        yield* harness.start;

        expect(harness.open).toHaveBeenCalledOnce();
        expect(harness.startRootRun).toHaveBeenCalledWith(
          expect.objectContaining({
            runtimePolicy: expect.objectContaining({ cwd: worktreePath }),
          }),
        );
        expect(harness.projection().runs.at(-1)?.status).toBe("running");
      }
    }).pipe(Effect.scoped, Effect.provide(layerRealGit)),
);

effectIt.effect("leaves a managed worktree folder without .git that holds user files", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const worktreesDir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-leftover-" });
    const worktreePath = path.join(worktreesDir, "project", "restore");
    yield* fileSystem.makeDirectory(path.join(worktreePath, "node_modules"), { recursive: true });
    yield* fileSystem.writeFileString(path.join(worktreePath, "notes.md"), "keep me");
    const harness = makeLocalCommandHarness({
      text: "Continue",
      worktreePath,
      worktreesDir,
      fileSystem,
      path,
      failReadsAfterRunning: true,
    });
    yield* harness.start;
    expect(harness.createWorktree).not.toHaveBeenCalled();
    expect(yield* fileSystem.readFileString(path.join(worktreePath, "notes.md"))).toBe("keep me");
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

effectIt.effect.each<{ async: boolean; exitCode: number | null; clearFails?: boolean }>([
  { async: false, exitCode: 0 },
  { async: false, exitCode: 1 },
  { async: true, exitCode: 0 },
])("restored setup respects async=$async, exitCode=$exitCode, clearFails=$clearFails", (input) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const worktreesDir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-restore-setup-" });
    const worktreePath = path.join(worktreesDir, "project", "restore");
    const setupStarted = yield* Deferred.make<void>();
    const setupDone = yield* Deferred.make<ProjectSetupScriptRunner.ProjectSetupScriptCompletion>();
    const completionObserved = yield* Deferred.make<void>();
    const harness = makeLocalCommandHarness({
      text: "Continue",
      worktreesDir,
      worktreePath,
      fileSystem,
      path,
      failReadsAfterRunning: true,
      runSetup: () =>
        withWorkspaceLease(worktreePath, Deferred.succeed(setupStarted, undefined)).pipe(
          Effect.as({
            status: "started",
            scriptId: "setup",
            scriptName: "Setup",
            scriptCommand: "setup",
            terminalId: "setup-test",
            cwd: worktreePath,
            async: input.async,
            completion: Deferred.await(setupDone).pipe(
              Effect.tap(() => Deferred.succeed(completionObserved, undefined)),
            ),
          }),
        ),
    });
    harness.createWorktree.mockImplementation(() =>
      fileSystem
        .makeDirectory(path.join(worktreePath, ".git"), { recursive: true })
        .pipe(Effect.as({} as never), Effect.orDie),
    );
    // A marker left behind would rerun setup on the retried start instead of opening the provider.
    if (input.clearFails === true)
      harness.setupDone.mockImplementation(() =>
        Effect.fail(
          PlatformError.systemError({
            _tag: "PermissionDenied",
            module: "FileSystem",
            method: "remove",
          }),
        ),
      );

    const startup = yield* harness.start.pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(setupStarted);
    if (input.async) yield* Fiber.join(startup);
    else expect(harness.open).not.toHaveBeenCalled();
    if (input.exitCode === null) {
      yield* Fiber.interrupt(startup);
    } else {
      yield* Deferred.succeed(setupDone, { exitCode: input.exitCode, durationMs: 0 });
      yield* Deferred.await(completionObserved);
      yield* Fiber.join(startup);
    }

    // Setup stays pending unless it succeeds, so a failed or stopped one runs on the next send.
    expect(harness.markSetupPending).toHaveBeenCalledWith(worktreePath);
    const scriptFailed = !input.async && input.exitCode !== 0;
    const failed = scriptFailed || input.clearFails === true;
    expect(harness.setupDone).toHaveBeenCalledTimes(scriptFailed ? 0 : 1);
    expect(harness.open).toHaveBeenCalledTimes(failed ? 0 : 1);
    if (input.exitCode === null) return;
    expect(harness.projection().runs.at(-1)?.status).toBe(failed ? "failed" : "running");
    if (scriptFailed) {
      expect(harness.projection().turnItems).toMatchObject([
        {
          type: "error",
          title: "Couldn't set up restored workspace",
          failure: {
            message: `Setup script exited with ${input.exitCode} in '${worktreePath}'.`,
          },
        },
      ]);
    } else if (failed) {
      expect(harness.projection().turnItems).toMatchObject([
        { type: "error", title: "Couldn't set up restored workspace" },
      ]);
    }
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

effectIt.effect("runs setup for a worktree a send recreated before dispatch", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const worktreesDir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-sent-setup-" });
    const worktreePath = path.join(worktreesDir, "project", "restore");
    yield* fileSystem.makeDirectory(path.join(worktreePath, ".git"), { recursive: true });
    const runSetup = vi.fn(() => Effect.succeed({ status: "no-script" as const }));
    const harness = makeLocalCommandHarness({
      text: "Continue",
      worktreesDir,
      worktreePath,
      fileSystem,
      failReadsAfterRunning: true,
      recreatedBeforeDispatch: true,
      runSetup,
    });
    yield* harness.start;
    expect(harness.createWorktree).not.toHaveBeenCalled();
    expect(runSetup).toHaveBeenCalledWith(expect.objectContaining({ worktreePath }));
    expect(harness.open).toHaveBeenCalledTimes(1);
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

effectIt.effect(
  "preserves recreation interrupts and retries, then fails the final attempt before provider start",
  () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const worktreesDir = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-recreate-failure-",
      });
      const worktreePath = path.join(worktreesDir, "project", "restore");
      const harness = makeLocalCommandHarness({
        text: "Continue",
        worktreesDir,
        worktreePath,
        fileSystem,
        path,
        failReadsAfterRunning: true,
      });
      harness.createWorktree.mockImplementationOnce(() => Effect.interrupt);
      harness.createWorktree.mockImplementation(() =>
        Effect.fail(
          new GitCommandError({
            operation: "worktree-add",
            command: "git worktree add",
            cwd: "/tmp/native-account-project",
            detail: "fatal: private git diagnostic",
          }),
        ),
      );

      const interrupted = yield* Effect.exit(harness.start);
      expect(interrupted._tag).toBe("Failure");
      if (interrupted._tag === "Failure")
        expect(Cause.hasInterruptsOnly(interrupted.cause)).toBe(true);
      expect(harness.events).toEqual([]);
      expect(harness.projection().runs.at(-1)?.status).toBe("starting");

      const retry = yield* Effect.result(harness.startWithRetry);
      expect(retry).toMatchObject({ _tag: "Failure", failure: { _tag: "ProviderTurnStartError" } });
      expect(harness.events).toEqual([]);
      expect(harness.projection().runs.at(-1)?.status).toBe("starting");

      yield* harness.start;
      expect(harness.createWorktree).toHaveBeenCalledTimes(3);
      expect(harness.writeIfRunCurrent).toHaveBeenCalledOnce();
      expect(harness.open).not.toHaveBeenCalled();
      expect(harness.startRootRun).not.toHaveBeenCalled();
      const projection = harness.projection();
      expect(projection.runs.at(-1)).toMatchObject({ status: "failed", startedAt: null });
      expect(projection.attempts[0]).toMatchObject({ status: "failed", startedAt: null });
      expect(projection.nodes[0]).toMatchObject({ status: "failed", startedAt: null });
      expect(projection.turnItems).toMatchObject([
        {
          type: "error",
          failure: {
            code: WORKSPACE_MISSING_ERROR_CODE,
            message: missingWorkspaceMessage(worktreePath),
          },
        },
      ]);
      expect(JSON.stringify(harness.events)).not.toContain("private git diagnostic");
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

effectIt.effect("recovers an abandoned failed turn before continuing its native conversation", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "Continue",
      previousTurn: { runStatus: "failed", turnStatus: "running" },
    });

    yield* harness.start;

    expect(harness.interruptTurn).toHaveBeenCalledOnce();
    expect(harness.projection().runs.at(-1)?.status).toBe("running");
    expect(harness.projection().providerTurns[0]).toMatchObject({
      status: "interrupted",
      completedAt: expect.anything(),
    });
    expect(harness.startRootRun).toHaveBeenCalledOnce();
    expect(harness.startRootRun.mock.calls[0]?.[0].providerThread.nativeThreadRef?.nativeId).toBe(
      "existing-native-conversation",
    );
  }),
);

effectIt.effect(
  "recovers a running turn its interrupted run left behind on a superseded attempt",
  () =>
    Effect.gen(function* () {
      const harness = makeLocalCommandHarness({
        text: "Continue",
        previousTurn: { runStatus: "interrupted", turnStatus: "running", supersededTurn: true },
      });

      yield* harness.start;

      expect(harness.interruptTurn).toHaveBeenCalledOnce();
      // The steered attempt's turn was already interrupted in the fixture; the
      // repair this asserts is the running turn left on the superseded attempt.
      const abandoned = harness
        .projection()
        .providerTurns.find((turn) => turn.id === ProviderTurnId.make("previous-provider-turn"));
      expect(abandoned).toMatchObject({
        status: "interrupted",
        completedAt: expect.anything(),
      });
      expect(harness.projection().runs.at(-1)?.status).toBe("running");
      expect(harness.startRootRun).toHaveBeenCalledOnce();
    }),
);

const ran = { status: "completed", checkpoint: "ready" };
const removed = { status: "cancelled", checkpoint: null };
// A queued message whose prompt now belongs to the run at `ordinal`.
const steeredInto = (ordinal: number) => ({ ...removed, steeredInto: `run-${ordinal}` });
effectIt.effect.each([
  { label: "a queued message steered into it", runs: [ran, steeredInto(1)], source: 1 },
  { label: "a removed queued message", runs: [ran, removed], source: undefined },
  { label: "a queued message that ran", runs: [ran, ran], source: undefined },
  {
    label: "a message steered into the starting run",
    runs: [ran, steeredInto(3)],
    source: undefined,
  },
  {
    label: "a turn whose checkpoint was not captured",
    runs: [{ ...ran, checkpoint: "error" }, steeredInto(1)],
    source: undefined,
  },
  {
    label: "a failed run",
    runs: [{ ...ran, status: "failed" }, steeredInto(1)],
    source: undefined,
  },
])("starts a turn from the last turn's checkpoint after $label", (input) =>
  Effect.gen(function* () {
    const ordinal = input.runs.length + 1;
    const runs = [
      ...input.runs.flatMap((run, index) =>
        run === null
          ? []
          : [
              {
                ...run,
                id: `run-${index + 1}`,
                userMessageId: `message-${index + 1}`,
                ordinal: index + 1,
                checkpointId: run.checkpoint === null ? null : `checkpoint-${index + 1}`,
              },
            ],
      ),
      {
        id: `run-${ordinal}`,
        userMessageId: "message-starting",
        ordinal,
        status: "starting",
        checkpoint: null,
        checkpointId: null,
      },
    ];

    const source = yield* ProviderTurnStart.findBaselineSourceOrdinal(
      runs as unknown as Parameters<typeof ProviderTurnStart.findBaselineSourceOrdinal>[0],
      { ordinal },
      (messageId) => {
        const queued = runs.find((run) => run.userMessageId === messageId);
        return Effect.succeed(
          queued !== undefined && "steeredInto" in queued
            ? ({
                type: "user_message",
                inputIntent: "promoted_queued_to_steer",
                runId: queued.steeredInto,
              } as OrchestrationV2TurnItem)
            : null,
        );
      },
      (checkpointId) => {
        const owner = runs.find((run) => run.checkpointId === checkpointId);
        return Effect.succeed({
          checkpoints:
            owner === undefined
              ? []
              : [
                  {
                    id: checkpointId,
                    runId: owner.id,
                    appRunOrdinal: owner.ordinal,
                    status: owner.checkpoint,
                  } as OrchestrationV2Checkpoint,
                ],
        });
      },
    );
    expect(source).toBe(input.source);
  }),
);

effectIt.effect("sends new steering text when restarting a manual continuation", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "New steering instruction",
      manualContinuation: true,
      steeringRestart: true,
      nativeResumeUnsupported: true,
      sideChat: { contextRun: "delivered" },
    });
    yield* harness.start;
    expect(harness.startTurn.mock.calls[0]?.[0].message.text).toBe("New steering instruction");
    expect(harness.startRootRun.mock.calls[0]?.[0].resume).toBe(false);
  }),
);

effectIt.effect("refuses unsupported resume instead of manufacturing a user prompt", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "",
      manualContinuation: true,
      nativeResumeUnsupported: true,
      sideChat: { contextRun: "delivered" },
    });
    yield* harness.start;
    expect(harness.startTurn).not.toHaveBeenCalled();
    expect(harness.startRootRun).not.toHaveBeenCalled();
    expect(harness.settledRuns).toEqual(["failed"]);
    expect(harness.projection().turnItems).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          type: "error",
          failure: expect.objectContaining({
            message:
              "This provider cannot resume without a new message. Send a message to continue.",
          }),
        }),
      ]),
    );
  }),
);

effectIt.effect.each([
  { contextRun: "current", runtimeMode: "full-access", context: "SIDE_CHAT_CONTEXT" },
  { contextRun: "failed", runtimeMode: "full-access", context: "SIDE_CHAT_CONTEXT" },
  { contextRun: "delivered", runtimeMode: "full-access", context: "" },
  { contextRun: "delivered", runtimeMode: "full-access", context: "", unsentResume: true },
  {
    contextRun: "delivered",
    runtimeMode: "full-access",
    context: "",
    unsentResume: true,
    acceptedResume: true,
  },
  {
    contextRun: "current",
    threadRuntimeMode: "approval-required",
    runtimeMode: "approval-required",
    context: "SIDE_CHAT_CONTEXT",
  },
] as const)(
  "sends side chat context inline once, for the first turn that reaches the provider: %j",
  ({ runtimeMode, context, ...sideChat }) =>
    Effect.gen(function* () {
      const harness = makeLocalCommandHarness({
        text: "",
        manualContinuation: true,
        sideChat,
      });

      yield* harness.start;

      expect(harness.open).toHaveBeenCalledWith(
        expect.objectContaining({ runtimePolicy: expect.objectContaining({ runtimeMode }) }),
      );
      const resendsOriginal =
        "unsentResume" in sideChat &&
        (!("acceptedResume" in sideChat) || "restartedResume" in sideChat);
      const texts = harness.startTurn.mock.calls.map(([turn]) => turn.message.text);
      expect(texts).toHaveLength(1);
      if (resendsOriginal || context === "") {
        expect(texts[0]).toBe(
          withInlineContext(context, resendsOriginal ? "Original request" : ""),
        );
      } else {
        // A resume that has to carry context still tells the agent to continue.
        const contextPrefix = withInlineContext(context, "");
        expect(texts[0]?.startsWith(contextPrefix)).toBe(true);
        expect(texts[0]?.slice(contextPrefix.length).trim()).not.toBe("");
      }
      expect(harness.startTurn.mock.calls[0]?.[0].resume === true).toBe(
        context === "" && !resendsOriginal,
      );
      expect(harness.projection().contextHandoffs).toMatchObject([
        {
          id: "side-chat-context",
          toProviderThreadId: "new-provider-thread",
          delivery: { nativeThreadId: "side-chat-native", status: "inline" },
        },
      ]);
    }),
);

effectIt.effect.each([
  {
    nativeForkFrom: "idle",
    canForkWhileSourceRunning: false,
    sourceBoundary: "native",
    forks: true,
    transferStatus: "consumed",
    handoffIds: [],
  },
  {
    nativeForkFrom: "busy",
    canForkWhileSourceRunning: true,
    sourceBoundary: "native",
    forks: true,
    transferStatus: "consumed",
    handoffIds: [],
  },
  {
    nativeForkFrom: "busy",
    canForkWhileSourceRunning: false,
    sourceBoundary: "native",
    forks: false,
    transferStatus: "resolved_portable",
    handoffIds: ["side-chat-fork-context"],
  },
] as const)(
  "runs a planned native side chat fork when the parent is $nativeForkFrom with canForkWhileSourceRunning=$canForkWhileSourceRunning, sourceBoundary=$sourceBoundary and exposesNativeTurnId=$exposesNativeTurnId",
  ({ nativeForkFrom, sourceBoundary, forks, transferStatus, handoffIds, ...capability }) =>
    Effect.gen(function* () {
      const harness = makeLocalCommandHarness({
        text: "What is the main thread doing?",
        sideChat: { contextRun: "current", nativeForkFrom, sourceBoundary },
        ...capability,
      });

      yield* harness.start;

      expect(harness.forkThread).toHaveBeenCalledTimes(forks ? 1 : 0);
      // The parent's rolled-back turn is gone from its native conversation.
      expect(
        harness.forkThread.mock.calls[0]?.[0].sourceProviderTurns?.map((turn) => turn.id),
      ).toEqual(forks ? ["side-chat-parent-turn-1"] : undefined);
      if (forks) {
        expect(harness.forkThread).toHaveBeenCalledWith(
          expect.objectContaining({
            providerTurnId: "side-chat-parent-turn-1",
            message: expect.objectContaining({ text: "What is the main thread doing?" }),
          }),
        );
      }
      expect(harness.projection().contextTransfers).toMatchObject([
        { id: "side-chat-fork", status: transferStatus },
      ]);
      expect(harness.startTurn.mock.calls[0]?.[0].message.text.includes("PARENT_HISTORY")).toBe(
        !forks,
      );
      expect(harness.projection().providerThreads[0]?.handoffIds).toEqual(handoffIds);
    }),
);

effectIt.effect.each([
  { runStatus: "failed", turnStatus: "completed" },
  { runStatus: "completed", turnStatus: "completed" },
  { runStatus: "failed", turnStatus: "running", liveSession: false },
] as const)("continues without interrupting when recovery does not apply: %j", (previousTurn) =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({ text: "Continue", previousTurn });

    yield* harness.start;

    expect(harness.interruptTurn).not.toHaveBeenCalled();
    expect(harness.projection().runs.at(-1)?.status).toBe("running");
  }),
);

effectIt.effect("leaves delegated children to their own runs when the parent starts a turn", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "Continue",
      previousTurn: { runStatus: "completed", turnStatus: "completed" },
    });
    const projection = harness.projection();
    const completedChild = (origin: "provider_native" | "app_owned") => ({
      id: NodeId.make(`node:${origin}`),
      threadId: projection.thread.id,
      runId: projection.runs[0]!.id,
      parentNodeId: NodeId.make(`node:${origin}:parent`),
      origin,
      createdBy: "agent" as const,
      driver: ProviderDriverKind.make("codex"),
      providerInstanceId: ProviderInstanceId.make("codex"),
      providerThreadId: ProviderThreadId.make(`provider-thread:${origin}`),
      childThreadId: ThreadId.make(`thread:${origin}`),
      nativeTaskRef: null,
      prompt: "work",
      title: null,
      model: null,
      status: "completed" as const,
      result: "done",
      startedAt: null,
      completedAt: null,
      updatedAt: projection.updatedAt,
    });
    harness.setProjection({
      ...projection,
      subagents: [completedChild("provider_native"), completedChild("app_owned")],
    });

    yield* harness.start;

    // A delegated child thread has its own run on the shared session; a parent run that also
    // owns it ingests every one of the child's later items a second time.
    expect(harness.startRootRun.mock.calls[0]?.[0]).toMatchObject({
      relatedThreadIds: [ThreadId.make("thread:provider_native")],
      relatedProviderThreadIds: [ProviderThreadId.make("provider-thread:provider_native")],
    });
  }),
);

effectIt.effect("does not start another turn when abandoned-turn cleanup fails", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "Continue",
      previousTurn: { runStatus: "failed", turnStatus: "running", interruptFailure: true },
    });

    yield* harness.start;

    expect(harness.interruptTurn).toHaveBeenCalledOnce();
    expect(harness.startRootRun).not.toHaveBeenCalled();
    expect(harness.projection().runs.at(-1)?.status).toBe("failed");
  }),
);

effectIt.effect.each(["cleanup-first", "startup-first"])(
  "coordinates provider startup with %s",
  (order) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const workspaceRoot = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-start-" });
      const worktreePath = path.join(workspaceRoot, "project", "worktree");
      yield* fileSystem.makeDirectory(path.join(worktreePath, ".git"), { recursive: true });
      const release = yield* Deferred.make<void>();
      const openEntered = yield* Deferred.make<void>();
      const harness = makeLocalCommandHarness({
        text: "Continue",
        worktreePath,
        worktreesDir: workspaceRoot,
        fileSystem,
        path,
        failReadsAfterRunning: true,
      });
      harness.createWorktree.mockImplementation(() =>
        fileSystem
          .makeDirectory(path.join(worktreePath, ".git"), { recursive: true })
          .pipe(Effect.as({} as never), Effect.orDie),
      );
      const open = harness.open.getMockImplementation()!;
      harness.open.mockImplementation(() =>
        Effect.gen(function* () {
          expect(yield* fileSystem.exists(worktreePath).pipe(Effect.orDie)).toBe(true);
          yield* Deferred.succeed(openEntered, undefined);
          if (order === "startup-first") yield* Deferred.await(release);
          return yield* open();
        }),
      );
      let cleanupEntered = false;
      const cleanupEffect = withWorkspaceLease(
        worktreePath,
        Effect.gen(function* () {
          cleanupEntered = true;
          if (order === "cleanup-first") yield* Deferred.await(release);
          else {
            expect(harness.projection().providerSessions).toHaveLength(1);
            expect(harness.projection().runs.at(-1)?.status).toBe("running");
          }
          yield* fileSystem.remove(worktreePath, { recursive: true, force: true });
        }),
      );
      const cleanup =
        order === "cleanup-first"
          ? yield* cleanupEffect.pipe(Effect.forkChild({ startImmediately: true }))
          : undefined;
      const startup = yield* harness.start.pipe(Effect.forkChild({ startImmediately: true }));
      if (order === "cleanup-first") expect(harness.open).not.toHaveBeenCalled();
      if (order === "startup-first") yield* Deferred.await(openEntered);
      const laterCleanup =
        order === "startup-first"
          ? yield* cleanupEffect.pipe(Effect.forkChild({ startImmediately: true }))
          : undefined;
      if (order === "startup-first") expect(cleanupEntered).toBe(false);
      yield* Deferred.succeed(release, undefined);
      if (cleanup !== undefined) yield* Fiber.join(cleanup);
      yield* Fiber.join(startup);
      if (laterCleanup !== undefined) yield* Fiber.join(laterCleanup);
      if (order === "cleanup-first") {
        expect(harness.createWorktree).toHaveBeenCalledWith(
          { cwd: "/tmp/native-account-project", refName: "feature/restore", path: worktreePath },
          expect.anything(),
        );
      }
      expect(harness.resolveRuntimePolicy).toHaveBeenCalledWith(
        expect.objectContaining({
          thread: expect.objectContaining({ worktreePath }),
        }),
      );
      expect(harness.open).toHaveBeenCalledWith(
        expect.objectContaining({
          runtimePolicy: expect.objectContaining({ cwd: worktreePath }),
        }),
      );
      expect(harness.startRootRun).toHaveBeenCalledWith(
        expect.objectContaining({
          appThread: expect.objectContaining({ worktreePath }),
          runtimePolicy: expect.objectContaining({ cwd: worktreePath }),
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

// regression: #12341 a turn start overlapping a checkpoint restore wrote into the checkout
// The filesystem is synchronous so the turn start either reaches the provider or parks on the
// lease before the restore is released; realPath models the symlink alias and missing worktrees.
effectIt.effect.each([
  {
    overlap: "a project-root thread during a restore of the project checkout",
    restorePath: "/tmp/native-account-project",
    worktreePath: undefined,
    realPaths: {},
    missing: [],
  },
  {
    overlap: "a directory inside the restoring checkout",
    restorePath: "/tmp/restore-overlap/checkout",
    worktreePath: "/tmp/restore-overlap/checkout/packages/app",
    realPaths: {},
    missing: [],
  },
] as const)(
  "does not start provider work in $overlap until the restore finishes",
  ({ restorePath, worktreePath, realPaths, missing }) =>
    Effect.gen(function* () {
      const order: Array<string> = [];
      const releaseRestore = yield* Deferred.make<void>();
      const restoreEntered = yield* Deferred.make<void>();
      const fileSystem = FileSystem.makeNoop({
        exists: () => Effect.succeed(true),
        realPath: (candidate) =>
          (missing as ReadonlyArray<string>).includes(candidate)
            ? Effect.fail(
                PlatformError.systemError({
                  _tag: "NotFound",
                  module: "FileSystem",
                  method: "realPath",
                  pathOrDescriptor: candidate,
                }),
              )
            : Effect.succeed((realPaths as Record<string, string>)[candidate] ?? candidate),
      });
      const harness = makeLocalCommandHarness({
        text: "Continue",
        ...(worktreePath === undefined ? {} : { worktreePath }),
        fileSystem,
        failReadsAfterRunning: true,
      });
      const open = harness.open.getMockImplementation()!;
      harness.open.mockImplementation(() =>
        Effect.sync(() => order.push("provider session opened")).pipe(Effect.andThen(open())),
      );
      // The reservation CheckpointRollbackServiceV2.execute holds around its
      // isolation check, provider rollback, and git restore of `restorePath`.
      const restore = yield* withCheckpointRestoreReservation(
        fileSystem,
        yield* Path.Path,
        restorePath,
        Deferred.succeed(restoreEntered, undefined).pipe(
          Effect.andThen(Deferred.await(releaseRestore)),
          Effect.andThen(Effect.sync(() => order.push("checkpoint files restored"))),
        ),
      ).pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(restoreEntered);
      const startup = yield* harness.start.pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.succeed(releaseRestore, undefined);
      yield* Fiber.join(restore);
      yield* Fiber.join(startup);
      expect(order).toEqual(["checkpoint files restored", "provider session opened"]);
    }).pipe(Effect.provide(Path.layer)),
);

effectIt.effect("reads current startup state after waiting for the workspace lease", () =>
  Effect.gen(function* () {
    const worktreePath = "/tmp/provider-start-fresh-state";
    const release = yield* Deferred.make<void>();
    const readEntered = yield* Deferred.make<void>();
    const harness = makeLocalCommandHarness({
      text: "Continue",
      worktreePath,
      failReadsAfterRunning: true,
    });
    harness.getThreadRecords.mockImplementationOnce(() =>
      Deferred.succeed(readEntered, undefined).pipe(Effect.as(harness.projection())),
    );
    const holder = yield* withWorkspaceLease(worktreePath, Deferred.await(release)).pipe(
      Effect.forkChild({ startImmediately: true }),
    );
    const startup = yield* harness.start.pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(readEntered);
    expect(harness.getTurnStartContext).not.toHaveBeenCalled();
    const projection = harness.projection();
    harness.setProjection({
      ...projection,
      runs: projection.runs.map((run) => ({ ...run, status: "running" })),
    });
    yield* Deferred.succeed(release, undefined);
    yield* Fiber.join(holder);
    yield* Fiber.join(startup);
    expect(harness.open).not.toHaveBeenCalled();
    expect(harness.startRootRun).not.toHaveBeenCalled();
  }),
);

// regression: #15784 superseded provider startups kept running
effectIt.effect.each([
  { boundary: "policy resolution", loss: "replaced" },
  { boundary: "session opening", loss: "interrupted" },
])("does not continue startup when $loss during $boundary", ({ boundary, loss }) =>
  Effect.gen(function* () {
    const entered = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    const gate = Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release)));
    const harness = makeLocalCommandHarness({ text: "Continue" });
    const projection = harness.projection();
    const providerThread = projection.providerThreads[0]!;
    const ensureThread = vi.fn(() => Effect.succeed(providerThread));
    const resumeThread = vi.fn(() => Effect.succeed(providerThread));
    const forkThread = vi.fn(() => Effect.succeed(providerThread));
    harness.open.mockReturnValue(
      (boundary === "session opening" ? gate : Effect.void).pipe(
        Effect.as({
          driver: providerThread.driver,
          ensureThread,
          resumeThread,
          forkThread,
        } as never),
      ),
    );
    if (boundary === "policy resolution") {
      harness.resolveRuntimePolicy.mockReturnValue(
        gate.pipe(Effect.as({ cwd: "/tmp/native-account-command" } as never)),
      );
    }

    const startup = yield* harness.start.pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(entered);
    const current = harness.projection();
    const replacementId = RunAttemptId.make("replacement-attempt");
    const updated = {
      ...current,
      runs: current.runs.map((candidate) =>
        loss === "replaced"
          ? { ...candidate, activeAttemptId: replacementId }
          : { ...candidate, status: "interrupted" as const, completedAt: current.updatedAt },
      ),
      attempts:
        loss === "replaced"
          ? [...current.attempts, { ...current.attempts[0]!, id: replacementId, attemptOrdinal: 2 }]
          : current.attempts,
    };
    harness.setProjection(updated);
    yield* Deferred.succeed(release, undefined);
    yield* Fiber.join(startup);

    expect(harness.open).toHaveBeenCalledTimes(boundary === "session opening" ? 1 : 0);
    expect(ensureThread).not.toHaveBeenCalled();
    expect(resumeThread).not.toHaveBeenCalled();
    expect(forkThread).not.toHaveBeenCalled();
    expect(harness.startRootRun).not.toHaveBeenCalled();
    expect(harness.writeIfRunCurrent).not.toHaveBeenCalled();
    expect(harness.events).toEqual([]);
    expect(harness.projection()).toEqual(updated);
  }),
);

effectIt.effect("starts another provider in the same checkout while a turn is pending", () =>
  Effect.gen(function* () {
    const worktreePath = "/tmp/provider-start-shared-checkout";
    const turnEntered = yield* Deferred.make<void>();
    const releaseTurn = yield* Deferred.make<void>();
    const first = makeLocalCommandHarness({
      text: "Continue",
      worktreePath,
      failReadsAfterRunning: true,
    });
    const second = makeLocalCommandHarness({
      text: "Continue",
      worktreePath,
      failReadsAfterRunning: true,
    });
    first.startRootRun.mockImplementation(() =>
      Deferred.succeed(turnEntered, undefined).pipe(Effect.andThen(Deferred.await(releaseTurn))),
    );
    const pending = yield* first.start.pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(turnEntered);
    yield* second.start;
    expect(second.startRootRun).toHaveBeenCalledOnce();
    expect(second.projection().runs.at(-1)?.status).toBe("running");
    yield* Deferred.succeed(releaseTurn, undefined);
    yield* Fiber.join(pending);
  }),
);

effectIt.effect("terminalizes a starting run when its provider session cannot open", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "Continue",
      openFailure: new Error("DESCRIPTION is not valid ACP JSON"),
    });

    yield* harness.start;

    expect(harness.open).toHaveBeenCalledOnce();
    expect(harness.startRootRun).not.toHaveBeenCalled();
    expect(harness.writeIfRunCurrent).toHaveBeenCalledWith(
      expect.objectContaining({
        activeAttemptId: harness.attemptId,
        expectedStatus: "starting",
      }),
    );
    const projection = harness.projection();
    expect(projection.runs.at(-1)).toMatchObject({ status: "failed", startedAt: null });
    expect(harness.settledRuns).toEqual(["failed"]);
    expect(projection.attempts[0]).toMatchObject({ status: "failed", startedAt: null });
    expect(projection.nodes[0]).toMatchObject({ status: "failed", startedAt: null });
    expect(projection.turnItems).toMatchObject([
      {
        type: "error",
        status: "failed",
        failure: {
          class: "provider_error",
          message: "DESCRIPTION is not valid ACP JSON",
        },
      },
    ]);
  }),
);

effectIt.effect("leaves the run starting when a session-open failure will be retried", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "Continue",
      openFailure: new Error("provider session rejected"),
    });

    const error = yield* harness.startWithRetry.pipe(Effect.flip);

    expect(error._tag).toBe("ProviderTurnStartError");
    expect(harness.writeIfRunCurrent).not.toHaveBeenCalled();
    expect(harness.projection().runs.at(-1)?.status).toBe("starting");
  }),
);

effectIt.effect("fails the run without a retry when the provider needs sign-in", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "Continue",
      openFailure: new ProviderAdapter.ProviderAdapterOpenSessionError({
        driver: ProviderDriverKind.make("antigravity"),
        providerSessionId: ProviderSessionId.make("new-provider-session"),
        requiresSignIn: true,
      }),
    });

    yield* harness.startWithRetry;

    expect(harness.open).toHaveBeenCalledOnce();
    expect(harness.projection().runs.at(-1)?.status).toBe("failed");
    expect(harness.projection().turnItems).toMatchObject([
      {
        type: "error",
        status: "failed",
        failure: {
          class: "provider_error",
          message: "Failed to open antigravity provider session new-provider-session.",
        },
      },
    ]);
  }),
);

effectIt.effect("fails the run instead of replacing a native thread another client holds", () =>
  Effect.gen(function* () {
    const detail = "This conversation is open in another Codex client.";
    const harness = makeLocalCommandHarness({
      text: "Continue",
      resumeFailure: new ProviderAdapter.ProviderAdapterThreadInUseError({
        driver: ProviderDriverKind.make("codex"),
        providerThreadId: ProviderThreadId.make("new-provider-thread"),
        detail,
        cause: new Error("thread native-resume-thread already has an active writer"),
      }),
    });

    const exit = yield* Effect.exit(harness.start);

    expect(harness.fallbackEnsureThread).not.toHaveBeenCalled();
    expect(exit._tag).toBe("Success");
    expect(harness.startRootRun).not.toHaveBeenCalled();
    const projection = harness.projection();
    expect(projection.providerThreads.at(-1)?.nativeThreadRef?.nativeId).toBe(
      "native-resume-thread",
    );
    expect(projection.contextHandoffs).toEqual([]);
    expect(projection.runs.at(-1)).toMatchObject({ status: "failed", startedAt: null });
    expect(projection.turnItems).toMatchObject([
      {
        type: "error",
        title: "Provider turn failed to start",
        failure: { class: "provider_error", message: detail },
      },
    ]);
  }),
);

effectIt.effect.each(["not_loaded"] as const)(
  "signs out the existing native provider before opening the newly selected provider with status %s",
  (providerThreadStatus) =>
    Effect.gen(function* () {
      const harness = makeLocalCommandHarness({ text: "/logout", previousNativeSession: true });
      const initial = harness.projection();
      harness.setProjection({
        ...initial,
        providerThreads: initial.providerThreads.map((thread) =>
          thread.id === "new-provider-thread"
            ? { ...thread, status: providerThreadStatus }
            : thread,
        ),
      });

      yield* harness.start;
      yield* harness.start;

      expect(harness.tryHandlePromptCommand).toHaveBeenCalledExactlyOnceWith({
        instanceId: harness.oldInstanceId,
        text: "/logout",
        hasAttachments: false,
        sentByPerson: true,
      });
      expect(harness.open).not.toHaveBeenCalled();
      expect(harness.startRootRun).not.toHaveBeenCalled();
      const projection = harness.projection();
      expect(projection.runs.at(-1)?.status).toBe("completed");
      expect(projection.attempts[0]?.status).toBe("completed");
      expect(projection.nodes[0]?.status).toBe("completed");
      expect(projection.turnItems).toMatchObject([
        {
          type: "command_execution",
          title: "Provider signed out",
          output: "Provider signed out",
          status: "completed",
        },
      ]);
      expect(projection.providerTurns).toEqual([]);
      expect(projection.checkpoints).toEqual([]);
      expect(
        projection.providerThreads.find((thread) => thread.id === "new-provider-thread")?.status,
      ).toBe(providerThreadStatus);
    }),
);

effectIt.effect.each([
  { name: "an agent", createdBy: "agent" as const },
  // A scheduled delivery keeps its task author's createdBy.
  { name: "a scheduled task", scheduledTaskId: ScheduledTaskId.make("task") },
])("does not let $name sign a provider out", ({ name: _name, ...sender }) =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "/logout",
      ...sender,
      previousNativeSession: true,
    });

    yield* harness.start;

    expect(harness.tryHandlePromptCommand).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ sentByPerson: false }),
    );
  }),
);

effectIt.effect("starts idle compaction with the scheduler's latest cache evidence", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "/compact",
      createdBy: "agent",
      previousMessages: ["Continue the work"],
      nativeTurn: true,
      newClaudeSession: "idle-compaction-session",
    });
    harness.updateProjection((current) => ({
      ...current,
      messages: current.messages.map((message) =>
        message.text === "/compact"
          ? { ...message, idleCompaction: "beforeCacheExpires" }
          : message,
      ),
    }));
    harness.tryHandlePromptCommand.mockReturnValue(Effect.succeed(false));
    const reportedAt = DateTime.makeUnsafe("2026-09-04T12:00:00Z");
    const expiry = DateTime.add(reportedAt, { hours: 1 });
    const current = harness.projection();
    const read = harness.getThreadRecords.getMockImplementation()!;
    harness.getThreadRecords.mockImplementation((threadId, fields, filter) =>
      filter?.latestProviderTurnUsageOnly === true
        ? Effect.succeed({
            ...current,
            providerTurns: [
              {
                id: ProviderTurnId.make("cache-usage-turn"),
                providerThreadId: current.providerThreads[0]!.id,
                nodeId: current.nodes[0]!.id,
                runAttemptId: null,
                nativeTurnRef: null,
                ordinal: 1,
                status: "completed",
                startedAt: reportedAt,
                completedAt: reportedAt,
                tokenUsage: {
                  usedTokens: 150_000,
                  updatedAt: DateTime.formatIso(reportedAt),
                  promptCacheExpiresAt: DateTime.formatIso(expiry),
                },
              },
            ],
          })
        : read(threadId, fields, filter),
    );

    yield* harness.start;
    expect(harness.startRootRun).toHaveBeenCalledWith(
      expect.objectContaining({ idleCompaction: true, promptCacheExpiresAt: expiry }),
    );
  }),
);

for (const previousMessages of [[], ["/compact", " /COMPACT "]]) {
  effectIt.effect(
    `rejects compaction without conversation context after ${previousMessages.length} prior compactions`,
    () =>
      Effect.gen(function* () {
        const harness = makeLocalCommandHarness({ text: "/compact", previousMessages });

        yield* harness.start;

        expect(harness.open).not.toHaveBeenCalled();
        expect(harness.tryHandlePromptCommand).not.toHaveBeenCalled();
        expect(harness.startRootRun).not.toHaveBeenCalled();
        expect(harness.projection().runs.at(-1)?.status).toBe("failed");
        expect(harness.projection().turnItems).toMatchObject([
          {
            type: "error",
            failure: {
              class: "validation_error",
              message: "Start a conversation before compacting this thread.",
            },
          },
        ]);
      }),
  );
}

effectIt.effect("registers a new Claude session's pacing before its first provider request", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({
      text: "Run the checks.",
      nativeTurn: true,
      newClaudeSession: "new-session",
    });
    harness.updateProjection((current) => ({
      ...current,
      thread: { ...current.thread, paced: { windows: ["5h", "7d"] } },
    }));
    const driver = ProviderDriverKind.make("claudeAgent");
    const hubId = UsageLimitSourceId.make("test-hub");
    const hub = { url: "http://test-hub.invalid", managementKey: "test-only" };
    const pace = vi.fn<UsageLimitSources.UsageLimitSources["Service"]["pace"]>(() => Effect.void);
    let paceAtSubmission: typeof pace.mock.calls = [];
    harness.startTurn.mockImplementation(() =>
      Effect.sync(() => {
        paceAtSubmission = [...pace.mock.calls];
      }),
    );
    yield* harness.start.pipe(
      Effect.provide(
        ClaudePacing.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([
                  {
                    instanceId: harness.newInstanceId,
                    driver,
                    auth: { type: "customEndpoint", endpoint: hub.url },
                  } as never,
                ]),
              }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({
                current: Effect.succeed([
                  { id: hubId, kind: "cliproxy", origin: hub.url, accounts: [{ driver }] } as never,
                ]),
                hub: () => Effect.succeed(hub),
                pace,
              }),
            ),
          ),
        ),
      ),
    );
    expect(harness.startTurn).toHaveBeenCalledOnce();
    expect(paceAtSubmission).toEqual([[hub, ["new-session"], ["5h", "7d"], expect.any(String)]]);
  }),
);

effectIt.effect("starts one provider turn with the queued reports in delivery order", () =>
  Effect.gen(function* () {
    const harness = makeLocalCommandHarness({ text: "First report.", nativeTurn: true });
    const projection = harness.projection();
    const run = projection.runs[0]!;
    const first = {
      ...projection.messages[0]!,
      createdBy: "agent" as const,
      creationSource: "mcp" as const,
      senderThreadId: ThreadId.make("sender:first"),
    };
    const second = {
      ...first,
      id: MessageId.make("message:second"),
      senderThreadId: ThreadId.make("sender:second"),
      text: "Second report.",
    };
    const restored = {
      ...second,
      id: MessageId.make("message:restored"),
      runId: RunId.make("run:restored"),
      text: "Restored to the queue.",
    };
    harness.setProjection({
      ...projection,
      runs: [
        {
          ...run,
          queuedReportMessageIds: [second.id, restored.id],
        },
      ],
      messages: [restored, second, first],
    });

    yield* harness.start;

    expect(harness.startRootRun).toHaveBeenCalledOnce();
    expect(harness.startRootRun.mock.calls[0]?.[0].message.text).toBe(
      [
        '[T3 Code: the agent in T3 thread "sender:first" sent this message, not the user.]',
        "First report.",
        '[T3 Code: the agent in T3 thread "sender:second" sent this message, not the user.]',
        "Second report.",
      ].join("\n\n"),
    );
  }),
);

effectIt.effect(
  "rebuilds a combined report with its passive FYI when starting a recorded batch",
  () =>
    Effect.gen(function* () {
      const harness = makeLocalCommandHarness({ text: "Read pending messages.", nativeTurn: true });
      const projection = harness.projection();
      const run = projection.runs[0]!;
      const lead = {
        ...projection.messages[0]!,
        createdBy: "agent" as const,
        creationSource: "mcp" as const,
        senderThreadId: ThreadId.make("sender:lead"),
      };
      const reporter = ThreadId.make("sender:reporter");
      const fyi = {
        ...lead,
        id: MessageId.make("message:fyi"),
        senderThreadId: reporter,
        text: "Build finished.",
        createdBy: "agent" as const,
        creationSource: "mcp" as const,
      };
      const report = {
        ...lead,
        id: MessageId.make("message:report"),
        notification: {
          source: { kind: "reporting_thread" as const, childThreadId: reporter },
          summary: "Reporter finished",
          outcome: "completed" as const,
        },
        text: "[T3 Code: Reporter finished.]\n\nIts final message:\nLatest answer.",
      };
      harness.setProjection({
        ...projection,
        runs: [
          { ...run, queuedReportMessageIds: [fyi.id, report.id] },
          {
            ...run,
            id: RunId.make("run:fyi"),
            userMessageId: fyi.id,
            status: "cancelled",
            inboxOnly: true,
          },
        ],
        messages: [lead, fyi, report],
      });

      yield* harness.start;

      const prompt = harness.startRootRun.mock.calls[0]?.[0].message.text;
      expect(prompt).toContain("finished 1 turn and sent 1 FYI");
      expect(prompt).toContain("FYI: Build finished.");
      expect(prompt).toContain("Latest answer.");
      expect(prompt?.endsWith("Read pending messages.")).toBe(true);
      expect(prompt?.match(/Build finished\./gu)).toHaveLength(1);
    }),
);

effectIt.effect("rejects citation expansion before opening a provider session", () =>
  Effect.gen(function* () {
    const marker = serializeAssistantCitation({
      version: 1,
      environmentId: EnvironmentId.make("env"),
      threadId: ThreadId.make("thread"),
      messageId: MessageId.make("assistant"),
      text: "\u0001".repeat(8_000),
      start: 0,
      end: 8_000,
      prefix: "",
      suffix: "",
    });
    const text = "x".repeat(80_000) + marker;
    expect(text.length).toBeLessThan(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
    expect(expandAssistantCitationsForProvider(text).length).toBeGreaterThan(
      PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
    );
    const harness = makeLocalCommandHarness({ text });
    yield* harness.start;
    expect(harness.open).not.toHaveBeenCalled();
    expect(harness.startTurn).not.toHaveBeenCalled();
    expect(harness.projection().runs.at(-1)?.status).toBe("failed");
    expect(harness.projection().turnItems).toMatchObject([
      {
        type: "error",
        failure: { class: "validation_error", message: expect.stringContaining("120,000") },
      },
    ]);
    expect(harness.projection().messages[0]?.text).toBe(text);
  }),
);

describe("restored Codex hub holds", () => {
  const held = {
    instanceId: ProviderInstanceId.make("codex"),
    model: "gpt-5",
    funding: "plan-only",
    route: "hub",
    generation: "router-1",
    sourceId: UsageLimitSourceId.make("hub"),
    sourceIdentity: "identity-a",
  } as const;
  const sources = {
    [held.sourceId]: {
      kind: "cliproxy",
      url: "https://hub.test",
      managementKey: "k",
      enabled: true,
    },
  } as unknown as Parameters<typeof ProviderTurnStart.keepsCodexHold>[2];

  it.each([
    ["a failed launch read", { status: "unknown" }, sources, true],
    [
      "an unknown preview on the same source",
      { status: "unknown", route: "hub", context: { ...held, generation: "unverified" } },
      sources,
      true,
    ],
    [
      "an unreadable pool",
      { status: "unknown", route: "hub", context: { ...held, sourceIdentity: undefined } },
      sources,
      true,
    ],
    ["a source missing from a snapshot", { status: "unknown", route: "other" }, sources, true],
    [
      "a repointed source",
      { status: "unknown", route: "hub", context: { ...held, sourceIdentity: "identity-b" } },
      sources,
      false,
    ],
    ["a workspace now on native Codex", { status: "unknown", route: "native" }, sources, false],
    ["settings without the source", { status: "unknown" }, {}, false],
  ] as const)("only positive evidence releases one: %s", (_name, reading, configured, kept) => {
    expect(
      ProviderTurnStart.keepsCodexHold(
        held,
        reading as ThreadUsage.UsageVerdict,
        configured as never,
      ),
    ).toBe(kept);
  });
});
