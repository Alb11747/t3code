import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it, vi } from "@effect/vitest";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { OrchestrationV2ThreadProjectionJson } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { TextGenerationError } from "@t3tools/contracts/git";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import * as EventSink from "./EventSink.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as ThreadTitleRegeneration from "./ThreadTitleRegenerationService.ts";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as Duration from "effect/Duration";

const rejectWorktree = () => Effect.die("A Scratch launch must not create a worktree");
const noSecrets = () => Effect.die("Scratch schedules do not use secrets");
const scratchFolders = (
  overrides: Pick<
    ManagedProjectFolders.ManagedProjectFolders["Service"],
    "namedProjectsRoot" | "isScratchProject" | "folderForThread"
  >,
) =>
  Layer.succeed(ManagedProjectFolders.ManagedProjectFolders, {
    relocateScratchProject: Effect.void,
    scratchRoot: Effect.succeedSome("/scratch"),
    settledScratchRoot: Effect.succeedSome("/scratch"),
    ensureScratchProject: Effect.die("The project already exists"),
    createNamedProject: () => Effect.die("No named projects"),
    ...overrides,
  });

export function runThreadLaunchServiceForkSuite<E>({
  makeHarness,
  launchInput,
  projectId,
  otherProjectId,
  modelSelection,
}: {
  makeHarness: (options: {
    routerAliases?: Record<string, string>;
    dispatch?: (
      command: Parameters<ThreadManagement.ThreadManagementService["Service"]["dispatch"]>[0],
      dispatch: ThreadManagement.ThreadManagementService["Service"]["dispatch"],
    ) => ReturnType<ThreadManagement.ThreadManagementService["Service"]["dispatch"]>;
    generateBranchName?: TextGeneration.TextGeneration["Service"]["generateBranchName"];
    createWorktree?: GitWorkflow.GitWorkflowService["Service"]["createWorktree"];
    renameBranch?: GitWorkflow.GitWorkflowService["Service"]["renameBranch"];
    runSetup?: ProjectSetupScriptRunner.ProjectSetupScriptRunner["Service"]["runForThread"];
    managedFolders?: Layer.Layer<ManagedProjectFolders.ManagedProjectFolders>;
  }) => {
    layer: Layer.Layer<
      | WorktreeSetupTracker.WorktreeSetupTracker
      | ThreadLaunch.ThreadLaunchService
      | ThreadManagement.ThreadManagementService
      | Exclude<
          Layer.Services<typeof ScheduledTasks.layer>,
          | Layer.Success<typeof NodeCrypto.layer>
          | Layer.Success<typeof Scheduler.layer>
          | SecretRequests.SecretRequests
          | ManagedPolicy.ManagedPolicy
        >,
      E
    >;
  };
  launchInput: (input: {
    command: string;
    thread: string;
    message?: string;
    workspace?: ThreadLaunch.ThreadLaunchWorkspaceStrategy;
  }) => ThreadLaunch.ThreadLaunchInput & {
    threadId: ThreadId;
    createdBy: "user";
    creationSource: "web";
  };
  projectId: ProjectId;
  otherProjectId: ProjectId;
  modelSelection: ThreadLaunch.ThreadLaunchInput["modelSelection"];
}) {
  it.effect("stores a draft's account choice under the alias the hub's router uses now", () => {
    const harness = makeHarness({
      routerAliases: { "account-aaaaaaaaaaaaaaa1": "account-1111111111111111" },
      dispatch: (command, dispatch) =>
        dispatch(command).pipe(
          Effect.tap((result) =>
            Effect.sync(() => {
              // A second write could take back what the first turn stored about the move.
              assert.notEqual(command.type, "thread.account-choice.set");
              if (command.type !== "thread.create") return;
              const created = result.storedEvents.find(
                (stored) => stored.event.type === "thread.created",
              )?.event;
              assert.deepStrictEqual(
                created?.type === "thread.created" ? created.payload.accountChoice : undefined,
                {
                  sourceId: UsageLimitSourceId.make("hub"),
                  account: RouterAccountAlias.make("account-1111111111111111"),
                  stall: true,
                },
              );
              assert.isTrue(
                result.storedEvents.some((stored) => stored.event.type === "run.created"),
              );
            }),
          ),
        ),
    });
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const launched = yield* launches.launch({
        ...launchInput({
          command: "command:account",
          thread: "thread:account",
          message: "First turn",
        }),
        accountChoice: {
          sourceId: UsageLimitSourceId.make("hub"),
          account: RouterAccountAlias.make("account-aaaaaaaaaaaaaaa1"),
          stall: true,
        },
      });
      const projection = yield* threads.getThreadProjection(launched.threadId);
      assert.deepStrictEqual(projection.thread.accountChoice, {
        sourceId: UsageLimitSourceId.make("hub"),
        account: RouterAccountAlias.make("account-1111111111111111"),
        stall: true,
      });
    }).pipe(Effect.provide(harness.layer));
  });

  it.effect.each([
    { type: "root" },
    { type: "worktree", baseRef: "main", startFromOrigin: true },
    { type: "existing_worktree", worktreePath: "/old-checkout" },
  ] as const)("runs a Scratch thread in its own folder for workspace strategy %j", (workspace) =>
    Effect.gen(function* () {
      const claimed: Array<{ readonly threadId: ThreadId; readonly text: string }> = [];
      const setupStarted = yield* Deferred.make<string | null | undefined>();
      const harness = makeHarness({
        runSetup: ({ worktreePath }) =>
          Deferred.succeed(setupStarted, worktreePath).pipe(
            Effect.as({ status: "no-script" as const }),
          ),
        createWorktree: rejectWorktree,
        managedFolders: scratchFolders({
          namedProjectsRoot: "/projects",
          isScratchProject: (id) => Effect.succeed(id === projectId),
          folderForThread: (input) =>
            Effect.sync(() => {
              if (input.projectId !== projectId) return Option.none();
              claimed.push({ threadId: input.threadId, text: input.text });
              return Option.some(`/scratch/folder-${claimed.length}`);
            }),
        }),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const input = launchInput({
          command: "command:launch:scratch",
          thread: "thread:launch:scratch",
          message: "Convert these PNGs",
          workspace,
        });
        const launched = yield* launches.launch(input);
        assert.deepEqual(claimed, [{ threadId: launched.threadId, text: "Convert these PNGs" }]);
        assert.equal(launched.projection.thread.worktreePath, "/scratch/folder-1");
        assert.equal(yield* Deferred.await(setupStarted), "/scratch/folder-1");

        const retried = yield* launches.launch(input);
        assert.isTrue(retried.resumed);
        assert.lengthOf(claimed, 1);
        assert.equal(
          (yield* threads.getThreadProjection(launched.threadId)).thread.worktreePath,
          "/scratch/folder-1",
        );

        const other = yield* launches.launch({
          ...launchInput({
            command: "command:launch:scratch-other",
            thread: "thread:launch:scratch-other",
            message: "Elsewhere",
          }),
          projectId: otherProjectId,
        });
        assert.lengthOf(claimed, 1);
        assert.isNull(other.projection.thread.worktreePath);
      }).pipe(Effect.provide(harness.layer));
    }),
  );

  it.effect.each([
    { type: "worktree", baseRef: "main", startFromOrigin: true },
    { type: "existing_worktree", worktreePath: "/old-checkout" },
  ] as const)("replays a Scratch create before its initial message with strategy %j", (workspace) =>
    Effect.gen(function* () {
      const setupStarted = yield* Deferred.make<string | null | undefined>();
      const harness = makeHarness({
        runSetup: ({ worktreePath }) =>
          Deferred.succeed(setupStarted, worktreePath).pipe(
            Effect.as({ status: "no-script" as const }),
          ),
        createWorktree: rejectWorktree,
        managedFolders: scratchFolders({
          namedProjectsRoot: "/projects",
          isScratchProject: (id) => Effect.succeed(id === projectId),
          folderForThread: () => Effect.die("A replay must not claim another Scratch folder"),
        }),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const input = launchInput({
          command: "command:launch:scratch-partial-create",
          thread: "thread:launch:scratch-partial-create",
          message: "Resume the accepted Scratch thread",
          workspace,
        });
        yield* threads.dispatch({
          type: "thread.create",
          commandId: input.commandId,
          threadId: input.threadId,
          projectId,
          title: input.title,
          modelSelection,
          runtimeMode: input.runtimeMode,
          interactionMode: input.interactionMode,
          branch: null,
          worktreePath: "/scratch/already-claimed",
          createdBy: input.createdBy,
          creationSource: input.creationSource,
        });
        const launched = yield* launches.launch(input);
        assert.isFalse(launched.resumed);
        assert.equal(launched.projection.messages.length, 1);
        assert.equal(launched.projection.runs.length, 1);
        assert.deepEqual(launched.projection.runs[0]?.workspacePreparation, {
          type: "existing_worktree",
          worktreePath: "/scratch/already-claimed",
        });
        assert.equal(yield* Deferred.await(setupStarted), "/scratch/already-claimed");

        const replayed = yield* launches.launch(input);
        assert.isTrue(replayed.resumed);
      }).pipe(Effect.provide(harness.layer));
    }),
  );

  it.effect(
    "launches fresh Scratch folders for an unbound scheduled task with a saved worktree strategy",
    () =>
      Effect.gen(function* () {
        const setupStarted = yield* Deferred.make<string | null | undefined>();
        const claimed: ThreadId[] = [];
        const harness = makeHarness({
          runSetup: ({ worktreePath }) =>
            Deferred.succeed(setupStarted, worktreePath).pipe(
              Effect.as({ status: "no-script" as const }),
            ),
          createWorktree: rejectWorktree,
          managedFolders: scratchFolders({
            namedProjectsRoot: "/projects",
            isScratchProject: (id) => Effect.succeed(id === projectId),
            folderForThread: ({ threadId }) =>
              Effect.sync(() => {
                claimed.push(threadId);
                return Option.some(`/scratch/folder-${claimed.length}`);
              }),
          }),
        });
        const layerScheduledTasks = ScheduledTasks.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              harness.layer,
              NodeCrypto.layer,
              Scheduler.layer,
              ManagedPolicy.layerTest(),
              Layer.succeed(SecretRequests.SecretRequests, {
                answer: noSecrets,
                savedRef: noSecrets,
                consume: noSecrets,
                saveToFile: noSecrets,
                savePasted: noSecrets,
                savePastedRef: noSecrets,
              }),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const tasks = yield* ScheduledTasks.ScheduledTaskService;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const { task } = yield* tasks.upsert({
            id: ScheduledTaskId.make("scheduled-task:scratch-worktree"),
            title: "Scratch schedule",
            prompt: "SCHEDULER_REPRO_OK",
            enabled: false,
            schedule: { type: "interval", everyMs: 60_000 },
            projectId,
            threadId: null,
            workspaceStrategy: { type: "worktree", baseRef: "main", startFromOrigin: true },
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            createdBy: "agent",
            creationSource: "mcp",
          });
          for (let run = 1; run <= 2; run += 1) {
            const result = yield* tasks.runNow({ id: task.id });
            assert.equal(result.task.lastRunStatus, "succeeded");
            assert.lengthOf(claimed, run);
            const projection = yield* threads.getThreadProjection(claimed[run - 1]!);
            assert.equal(projection.thread.worktreePath, `/scratch/folder-${run}`);
            assert.equal(projection.messages[0]?.text, task.prompt);
            // Manual run ids include the trigger time; each tick is a new run.
            yield* TestClock.adjust(Duration.millis(1));
          }
          assert.notEqual(claimed[0], claimed[1]);
          yield* Deferred.await(setupStarted);
        }).pipe(Effect.provide(Layer.mergeAll(harness.layer, layerScheduledTasks)));
      }),
  );

  it.effect.each([
    { title: "Parser crash", branch: "t3/parser-crash" },
    { title: "修正", branch: "t3/fix-parser" },
  ])("chooses $branch when the title is $title and generation fails", ({ title, branch }) =>
    Effect.gen(function* () {
      const renamedTo = yield* Deferred.make<string>();
      const harness = makeHarness({
        renameBranch: (input) =>
          Deferred.succeed(renamedTo, input.newBranch).pipe(Effect.as({ branch: input.newBranch })),
        generateBranchName: () =>
          Effect.fail(new TextGenerationError({ operation: "generateBranchName", detail: "Down" })),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
        const launched = yield* launches.launch({
          ...launchInput({
            command: "launch:rename-from-title",
            thread: "thread:rename-from-title",
            message: "Fix parser",
            workspace: { type: "worktree", baseRef: "main" },
          }),
          title,
          titleRenamed: true,
        });
        yield* tracker.stream({ threadId: launched.threadId }).pipe(
          Stream.filter((snapshot) => snapshot?.phase === "done"),
          Stream.runHead,
        );
        assert.equal(yield* Deferred.await(renamedTo), branch);
      }).pipe(Effect.provide(harness.layer));
    }),
  );

  it.effect("lets branch naming run for as long as the worktree takes to create", () =>
    Effect.gen(function* () {
      const branchNameStarted = yield* Deferred.make<void>();
      const allowBranchName = yield* Deferred.make<void>();
      const checkoutStarted = yield* Deferred.make<void>();
      const allowCheckout = yield* Deferred.make<void>();
      const renamedTo = yield* Deferred.make<string>();
      const harness = makeHarness({
        generateBranchName: () =>
          Deferred.succeed(branchNameStarted, undefined).pipe(
            Effect.andThen(Deferred.await(allowBranchName)),
            Effect.as({ branch: "generated-branch" }),
          ),
        createWorktree: (input) =>
          Deferred.succeed(checkoutStarted, undefined).pipe(
            Effect.andThen(Deferred.await(allowCheckout)),
            Effect.as({
              worktree: {
                path: "/repo-worktrees/feature",
                refName: input.newRefName ?? input.refName,
              },
            }),
          ),
        renameBranch: (input) =>
          Deferred.succeed(renamedTo, input.newBranch).pipe(Effect.as({ branch: input.newBranch })),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        yield* launches.launch(
          launchInput({
            command: "launch:slow-checkout",
            thread: "thread:slow-checkout",
            message: "Start",
            workspace: { type: "worktree", baseRef: "main" },
          }),
        );
        yield* Deferred.await(branchNameStarted);
        yield* Deferred.await(checkoutStarted);
        // A large repository's checkout outlasts the timeout, and the name isn't needed before it.
        yield* TestClock.adjust("60 seconds");
        yield* Deferred.succeed(allowBranchName, undefined);
        yield* Deferred.succeed(allowCheckout, undefined);
        assert.equal(yield* Deferred.await(renamedTo), "generated-branch");
      }).pipe(Effect.provide(harness.layer));
    }),
  );
}

// Moved from ThreadLaunchService.test.ts: the mock harness upstream replaced with real layers.
export const projectId = ProjectId.make("project:launch-test");

export const otherProjectId = ProjectId.make("project:launch-other");

export const encodeThreadProjection = Schema.encodeEffect(OrchestrationV2ThreadProjectionJson);

export const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.1-codex",
} as const;

const project = {
  id: projectId,
  title: "Project",
  workspaceRoot: "/repo",
  repositoryIdentity: null,
  faviconPath: null,
  defaultModelSelection: modelSelection,
  defaultThreadEnvMode: null,
  scripts: [],
  trackedFolders: [],
  pinnedAt: null,
  archivedAt: null,
  createdAt: "2026-06-20T00:00:00.000Z",
  updatedAt: "2026-06-20T00:00:00.000Z",
  deletedAt: null,
} as const;

export const otherProject = {
  ...project,
  id: otherProjectId,
  title: "Other",
  workspaceRoot: "/other-repo",
} as const;

export const adapter = {
  instanceId: modelSelection.instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("provider execution is disabled in launch tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

export const claudeModelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-opus-5-5",
} as const;

export const claudeAdapter = {
  instanceId: claudeModelSelection.instanceId,
  driver: ProviderDriverKind.make("claudeAgent"),
  getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("provider execution is disabled in launch tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

export interface HarnessOptions {
  readonly databaseLayer?: NonNullable<
    Parameters<typeof ProviderReplayHarness.layerWithRegistry>[2]
  >["databaseLayer"];
  readonly closeTerminal?: TerminalManager.TerminalManager["Service"]["close"];
  readonly adapters?: ReadonlyArray<ProviderAdapter.ProviderAdapter["Service"]>;
  readonly managedFolders?: Layer.Layer<ManagedProjectFolders.ManagedProjectFolders>;
  /** Defaults to a project that tracks no repository, so worktrees are single checkouts. */
  readonly taskFolders?: Layer.Layer<TaskFolders.TaskFolders>;
  readonly createWorktree?: GitWorkflow.GitWorkflowService["Service"]["createWorktree"];
  readonly fetchWorktreeBaseCommit?: GitWorkflow.GitWorkflowService["Service"]["fetchWorktreeBaseCommit"];
  readonly remoteExists?: GitWorkflow.GitWorkflowService["Service"]["remoteExists"];
  readonly hasCommit?: GitWorkflow.GitWorkflowService["Service"]["hasCommit"];
  readonly renameBranch?: GitWorkflow.GitWorkflowService["Service"]["renameBranch"];
  readonly runSetup?: ProjectSetupScriptRunner.ProjectSetupScriptRunner["Service"]["runForThread"];
  readonly generateTitle?: TextGeneration.TextGeneration["Service"]["generateThreadTitle"];
  readonly generateBranchName?: TextGeneration.TextGeneration["Service"]["generateBranchName"];
  readonly serverSettings?: Parameters<typeof ServerSettings.layerTest>[0];
  readonly getLaunchSettings?: ServerSettings.ServerSettingsService["Service"]["getSettings"];
  readonly providers?: ReadonlyArray<ServerProvider>;
  readonly git?: Partial<GitWorkflow.GitWorkflowService["Service"]>;
  // Fork: what the CLI Proxy hub's router calls an alias now.
  readonly routerAliases?: Record<string, string>;
  readonly dispatch?: (
    command: Parameters<ThreadManagement.ThreadManagementService["Service"]["dispatch"]>[0],
    dispatch: ThreadManagement.ThreadManagementService["Service"]["dispatch"],
  ) => ReturnType<ThreadManagement.ThreadManagementService["Service"]["dispatch"]>;
  readonly isGitRepository?: CheckpointStore.CheckpointStore["Service"]["isGitRepository"];
}

export function makeHarness(options: HarnessOptions = {}) {
  const layerDatabase = options.databaseLayer ?? SqlitePersistence.layerMemory;
  const layerRegistry = ProviderAdapterRegistry.layerFromAdapters(options.adapters ?? [adapter]);
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: "thread-launch" },
    layerRegistry,
    { databaseLayer: layerDatabase, runEffectWorker: false },
  );
  const layerServerSettings = ServerSettings.layerTest(options.serverSettings);
  const layerReceipts = CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase));
  const layerThreadManagement = ThreadManagement.layer.pipe(
    Layer.provide(layerOrchestrator),
    Layer.provide(layerServerSettings),
    Layer.provide(layerReceipts),
  );
  const layerOutbox = EffectOutbox.layer.pipe(Layer.provide(layerDatabase));
  const createWorktree = vi.fn(
    options.createWorktree ??
      ((input) =>
        Effect.succeed({
          worktree: { path: "/repo-worktrees/feature", refName: input.newRefName, headSha: "abc" },
        } as never)),
  );
  const renameBranch = vi.fn(
    options.renameBranch ?? ((input) => Effect.succeed({ branch: input.newBranch })),
  );
  const removeWorktree = vi.fn(
    (_input: Parameters<GitWorkflow.GitWorkflowService["Service"]["removeWorktree"]>[0]) =>
      Effect.void,
  );
  const deleteLocalBranch = vi.fn(
    (_input: Parameters<GitWorkflow.GitWorkflowService["Service"]["deleteLocalBranch"]>[0]) =>
      Effect.void,
  );
  const runSetup = vi.fn(
    options.runSetup ?? (() => Effect.succeed({ status: "no-script" as const })),
  );
  const closeTerminal = vi.fn(options.closeTerminal ?? (() => Effect.void));
  const generateBranchName = vi.fn(
    options.generateBranchName ?? (() => Effect.succeed({ branch: "generated-branch" })),
  );
  const generateThreadTitle = vi.fn(
    options.generateTitle ?? (() => Effect.succeed({ title: "Generated title" })),
  );
  const layerExternalServices = Layer.mergeAll(
    WorktreeSetupTracker.layer,
    Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({ get: () => Effect.succeed(null) }),
    Layer.mock(TerminalManager.TerminalManager)({ close: closeTerminal }),
    Layer.mock(CheckpointStore.CheckpointStore)({
      isGitRepository: options.isGitRepository ?? (() => Effect.succeed(true)),
    }),
    Layer.succeed(ProjectService.ProjectService, {
      create: () => Effect.die("unused"),
      bootstrap: () => Effect.die("unused"),
      update: () => Effect.die("unused"),
      finishClone: () => Effect.die("unused"),
      delete: () => Effect.die("unused"),
      listPage: () => Effect.die("unused"),
      getById: (id) =>
        Effect.succeed(
          id === projectId
            ? Option.some(project)
            : id === otherProjectId
              ? Option.some(otherProject)
              : Option.none(),
        ),
      getByWorkspaceRoot: () => Effect.succeedSome(project),
      workspaceScanDirectory: () => Effect.die("unused"),
      snapshot: Effect.die("unused"),
      getShell: () => Effect.die("unused"),
      listShells: () => Effect.die("unused"),
      topologyRevision: Effect.succeed(0),
    }),
    Layer.mock(GitWorkflow.GitWorkflowService)({
      repositoryRoot: () => Effect.succeed(project.workspaceRoot),
      createWorktree,
      renameBranch,
      prepareWorktreeCheckout: () => Effect.succeed(Effect.succeed(null)),
      fetchWorktreeBaseCommit:
        options.fetchWorktreeBaseCommit ??
        (() => Effect.succeed({ commitSha: "remote-main-sha", remoteRefName: "origin/main" })),
      hasCommit: options.hasCommit ?? (() => Effect.succeed(false)),
      currentBranch: () => Effect.succeed(null),
      resolveWorktreeBaseRemote: () => Effect.succeed({ remoteName: "origin", branchName: "main" }),
      resolvePrimaryRemoteName: () => Effect.succeed("origin"),
      resolveDefaultBranchName: () => Effect.succeed("main"),
      remoteExists: options.remoteExists ?? (() => Effect.succeed(true)),
      remoteBranchExists: () => Effect.succeed(true),
      listLocalBranchNames: () => Effect.succeed([]),
      removeWorktree,
      deleteLocalBranch,
      ...options.git,
    }),
    Layer.succeed(ProjectSetupScriptRunner.ProjectSetupScriptRunner, {
      runForThread: runSetup,
    }),
    Layer.mock(TextGeneration.TextGeneration)({
      generateThreadTitle,
      generateBranchName,
    }),
    layerServerSettings,
    ProviderRegistryMock.layer(options.providers),
    options.taskFolders ??
      Layer.mock(TaskFolders.TaskFolders)({ plan: () => Effect.succeed(null) }),
    options.managedFolders ??
      Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
        namedProjectsRoot: "/projects",
        isScratchProject: () => Effect.succeed(false),
        folderForThread: () => Effect.succeedNone,
      }),
  );
  const interceptDispatch = options.dispatch;
  const layerLaunchThreads =
    interceptDispatch === undefined
      ? layerThreadManagement
      : Layer.effect(
          ThreadManagement.ThreadManagementService,
          Effect.gen(function* () {
            const threads = yield* ThreadManagement.ThreadManagementService;
            return ThreadManagement.ThreadManagementService.of({
              ...threads,
              dispatch: (command) => interceptDispatch(command, threads.dispatch),
            });
          }),
        ).pipe(Layer.provide(layerThreadManagement));
  const layerLaunch = ThreadLaunch.layer.pipe(
    Layer.provide(
      // The replay harness provides an empty TextGeneration mock; later entries must override it.
      Layer.mergeAll(
        layerOrchestrator,
        layerExternalServices,
        layerLaunchThreads,
        layerReceipts,
        ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer), Layer.provide(layerDatabase)),
        NodeServices.layer,
        IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
        options.getLaunchSettings === undefined
          ? Layer.empty
          : Layer.mock(ServerSettings.ServerSettingsService)({
              getSettings: options.getLaunchSettings,
            }),
        options.routerAliases === undefined
          ? Layer.empty
          : Layer.mock(UsageLimitSources.UsageLimitSources)({
              routerAlias: () => Effect.succeed((alias) => options.routerAliases?.[alias] ?? alias),
            }),
      ),
    ),
  );
  const layerProjectedProjects = Layer.mock(ProjectStore.ProjectStoreV2)({
    get: (requestedProjectId) =>
      Effect.succeed(
        requestedProjectId === projectId
          ? Option.some({
              projectId,
              title: project.title,
              workspaceRoot: project.workspaceRoot,
              defaultModelSelection: project.defaultModelSelection,
              defaultThreadEnvMode: null,
              hasCustomTitle: false,
              autoPull: false,
              faviconPath: null,
              projectIcon: null,
              scripts: project.scripts,
              trackedFolders: [],
              pinnedAt: null,
              archivedAt: null,
              createdAt: project.createdAt,
              updatedAt: project.updatedAt,
              deletedAt: project.deletedAt,
            })
          : Option.none(),
      ),
  });
  const layerTitleRegeneration = ThreadTitleRegeneration.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerThreadManagement,
        layerProjectedProjects,
        layerExternalServices,
        NodeServices.layer,
      ),
    ),
  );
  return {
    layer: Layer.mergeAll(
      layerLaunch,
      layerRegistry,
      layerThreadManagement,
      layerTitleRegeneration,
      layerOutbox,
      layerDatabase,
      layerExternalServices,
    ),
    layerOrchestrator,
    createWorktree,
    removeWorktree,
    deleteLocalBranch,
    renameBranch,
    generateBranchName,
    generateThreadTitle,
    runSetup,
    closeTerminal,
  };
}

export function launchInput(input: {
  readonly command: string;
  readonly thread: string;
  readonly message?: string;
  readonly workspace?: ThreadLaunch.ThreadLaunchWorkspaceStrategy;
}) {
  return {
    commandId: CommandId.make(input.command),
    threadId: ThreadId.make(input.thread),
    projectId,
    title: "New thread",
    modelSelection,
    runtimeMode: "full-access" as const,
    interactionMode: "default" as const,
    workspaceStrategy: input.workspace ?? { type: "root" as const },
    ...(input.message === undefined
      ? {}
      : {
          initialMessage: {
            messageId: MessageId.make(`${input.message}:id`),
            text: input.message,
            attachments: [],
          },
        }),
    createdBy: "user" as const,
    creationSource: "web" as const,
  };
}

export const forkSideChat = (
  threads: ThreadManagement.ThreadManagementService["Service"],
  sourceThreadId: ThreadId,
  suffix: string,
) => {
  const targetThreadId = ThreadId.make(`thread:side-chat:${suffix}`);
  return threads
    .dispatch({
      type: "thread.fork",
      commandId: CommandId.make(`fork:side-chat:${suffix}`),
      sourceThreadId,
      targetThreadId,
      sourcePoint: { type: "latest_stable" },
      sideChat: true,
      createdBy: "user",
      creationSource: "web",
    })
    .pipe(Effect.as(targetThreadId));
};

export const completeScheduledRun = Effect.fn("completeScheduledRun")(function* (
  taskId: ScheduledTaskId,
  threadId: ThreadId,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const tasks = yield* ScheduledTasks.ScheduledTaskService;
  const sink = yield* EventSink.EventSinkV2;
  const projection = yield* threads.getThreadProjection(threadId);
  const message = projection.messages.find((candidate) => candidate.scheduledTaskId === taskId);
  const run = projection.runs.find((candidate) => candidate.id === message?.runId);
  assert.isDefined(run);
  const completedAt = yield* DateTime.now;
  // This harness disables provider execution. Commit its terminal event explicitly.
  yield* sink.write({
    events: [
      {
        id: EventId.make(`scheduled-prompt-completed:${run!.id}`),
        type: "run.updated",
        threadId,
        runId: run!.id,
        occurredAt: completedAt,
        payload: { ...run!, status: "completed", completedAt },
      },
    ],
  });
  const settled = yield* tasks.subscribeList().pipe(
    Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === taskId)),
    Stream.filter((task) => task !== undefined && task.lastRunInProgress !== true),
    Stream.runHead,
  );
  assert.equal(Option.getOrThrow(settled)?.lastRunStatus, "succeeded");
});

export const preparationSettled = (threadId: ThreadId) =>
  Effect.gen(function* () {
    const threads = yield* ThreadManagement.ThreadManagementService;
    yield* threads.streamStoredEventsFrom({ threadId }).pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "run.updated" &&
          (stored.commandId?.endsWith(":release") === true ||
            stored.event.payload.status === "failed"),
      ),
      Stream.runHead,
    );
    return yield* threads.getThreadProjection(threadId);
  });

export const withRealGitRepo = <A, E, R>(
  run: (repo: {
    readonly directory: string;
    readonly cwd: string;
    readonly worktreePath: string;
    readonly command: (
      at: string,
      args: string[],
    ) => ReturnType<GitVcsDriver.GitVcsDriver["Service"]["execute"]>;
    readonly harness: (options?: HarnessOptions) => ReturnType<typeof makeHarness>;
  }) => Effect.Effect<A, E, R>,
) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const git = yield* GitVcsDriver.GitVcsDriver;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "launch-base-fallback-" });
    const cwd = `${directory}/repo`;
    const worktreePath = `${directory}/worktree`;
    yield* fs.makeDirectory(cwd);
    const command = (at: string, args: string[]) =>
      git.execute({ operation: "launch-test", cwd: at, args });
    yield* command(cwd, ["init", "-b", "beta"]);
    yield* command(cwd, ["config", "user.name", "Test"]);
    yield* command(cwd, ["config", "user.email", "test@example.test"]);
    const harness = (options: HarnessOptions = {}) =>
      makeHarness({
        hasCommit: ({ refName }) =>
          command(cwd, ["rev-parse", "--verify", `${refName}^{commit}`]).pipe(
            Effect.as(true),
            Effect.orElseSucceed(() => false),
          ),
        fetchWorktreeBaseCommit: (input) => git.fetchWorktreeBaseCommit({ ...input, cwd }),
        createWorktree: (input, progress) =>
          git.createWorktree({ ...input, cwd, path: worktreePath }, progress),
        ...options,
        git: {
          resolveWorktreeBaseRemote: (input) => git.resolveWorktreeBaseRemote({ ...input, cwd }),
          resolvePrimaryRemoteName: () => git.resolvePrimaryRemoteName(cwd),
          resolveDefaultBranchName: (_cwd, remoteName) =>
            git.resolveDefaultBranchName(cwd, remoteName),
          currentBranch: () =>
            command(cwd, ["symbolic-ref", "--quiet", "--short", "HEAD"]).pipe(
              Effect.map((result) => result.stdout.trim() || null),
              Effect.orElseSucceed(() => null),
            ),
          hasRefNamed: () => Effect.succeed(false),
          ...options.git,
        },
      });
    return yield* run({ directory, cwd, worktreePath, command, harness });
  }).pipe(
    Effect.provide(
      GitVcsDriver.layer.pipe(
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "launch-base-git-" })),
        Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
  );

export const concurrentTaskFolderUses = [
  "side chat",
  "side chat without a run",
  "independent launch",
] as const;
