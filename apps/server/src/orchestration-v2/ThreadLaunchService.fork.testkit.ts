const rejectWorktree = () => Effect.die("A Scratch launch must not create a worktree");
const noSecrets = () => Effect.die("Scratch schedules do not use secrets");
const scratchFolders = (
  overrides: Pick<
    ManagedProjectFolders.ManagedProjectFolders["Service"],
    "namedProjectsRoot" | "isScratchProject" | "folderForThread"
  >,
) =>
  Layer.succeed(ManagedProjectFolders.ManagedProjectFolders, {
    scratchRoot: Effect.succeedSome("/scratch"),
    settledScratchRoot: Effect.succeedSome("/scratch"),
    ensureScratchProject: Effect.die("The project already exists"),
    createNamedProject: () => Effect.die("No named projects"),
    ...overrides,
  });
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import { assert, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  ProjectId,
  RouterAccountAlias,
  ScheduledTaskId,
  ThreadId,
  TextGenerationError,
  UsageLimitSourceId,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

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
        yield* tracker.stream(launched.threadId).pipe(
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
