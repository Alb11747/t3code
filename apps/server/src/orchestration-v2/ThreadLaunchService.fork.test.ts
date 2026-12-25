import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import {
  CommandId,
  EventId,
  MessageId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { TextGenerationError } from "@t3tools/contracts/git";
import { reportedScheduledRunStatus } from "@t3tools/contracts/scheduledTask";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";
import {
  type TaskFoldersTestState,
  layerTaskFoldersWithGit,
} from "../workspace/TaskFolders.testkit.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as TestClock from "effect/testing/TestClock";
import * as TextGenerationOperations from "@t3tools/provider-core/server/textGenerationOperations";
import * as ProjectStore from "./ProjectStore.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import {
  adapter,
  claudeAdapter,
  claudeModelSelection,
  completeScheduledRun,
  concurrentTaskFolderUses,
  encodeThreadProjection,
  forkSideChat,
  launchInput,
  makeHarness,
  modelSelection,
  otherProject,
  otherProjectId,
  preparationSettled,
  projectId,
  runThreadLaunchServiceForkSuite,
  withRealGitRepo,
} from "./ThreadLaunchService.fork.testkit.ts";

// Fork: upstream replaced the mock harness these cases ran on with real layers;
// ThreadLaunchService.fork.testkit.ts keeps that harness.
describe("ThreadLaunchService fork suites (legacy harness)", () => {
  it.effect.each(
    (["new", "existing"] as const).flatMap((target) =>
      (["user", "agent"] as const).map((createdBy) => ({ target, createdBy })),
    ),
  )(
    "attributes $createdBy-configured automations in $target threads without changing their prompt",
    ({ target, createdBy }) => {
      const harness = makeHarness();
      const layerScheduledTasks = ScheduledTasks.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            harness.layer,
            NodeCrypto.layer,
            Scheduler.layer,
            Layer.mock(SecretRequests.SecretRequests)({}),
            ManagedPolicy.layerTest(),
            Layer.mock(RemoteDelegation.RemoteDelegation)({}),
          ),
        ),
      );
      return Effect.gen(function* () {
        const tasks = yield* ScheduledTasks.ScheduledTaskService;
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const existing =
          target === "existing"
            ? yield* launches.launch(
                launchInput({ command: "command:existing", thread: "thread:existing" }),
              )
            : null;
        const { task } = yield* tasks.upsert({
          id: ScheduledTaskId.make("scheduled-task:attribution"),
          title: "Daily audit",
          prompt: "Audit performance and crashes.",
          enabled: false,
          schedule: { type: "interval", everyMs: 60_000 },
          projectId,
          threadId: existing?.threadId ?? null,
          workspaceStrategy: { type: "root" },
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          createdBy,
          creationSource: createdBy === "agent" ? "mcp" : "web",
        });
        const result = yield* tasks.runNow({ id: task.id });
        assert.equal(reportedScheduledRunStatus(result.task), "running");
        const projectThreads = yield* threads.listProjectThreads({
          projectId,
          includeSubagents: false,
        });
        const thread =
          projectThreads.find((candidate) => candidate.id === existing?.threadId) ??
          projectThreads[0];
        assert.isDefined(thread);
        assert.equal(result.threadId, thread!.id);
        const projection = yield* threads.getThreadProjection(thread!.id);
        const wire = yield* encodeThreadProjection(projection);
        assert.equal(wire.messages[0]?.text, task.prompt);
        assert.equal(wire.messages[0]?.scheduledTaskId, task.id);
        assert.equal(wire.messages[0]?.createdBy, createdBy);
        const turnItem = wire.turnItems.find(
          (item): item is Extract<typeof item, { type: "user_message" }> =>
            item.type === "user_message",
        );
        assert.equal(turnItem?.text, task.prompt);
        assert.equal(turnItem?.scheduledTaskId, task.id);
        if (target === "existing") yield* completeScheduledRun(task.id, thread!.id);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(harness.layer, layerScheduledTasks, harness.layerOrchestrator),
        ),
      );
    },
  );

  it.effect("runs a thread-bound automation on the provider the thread uses now", () => {
    const harness = makeHarness({ adapters: [adapter, claudeAdapter] });
    const layerScheduledTasks = ScheduledTasks.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          harness.layer,
          NodeCrypto.layer,
          Scheduler.layer,
          Layer.mock(SecretRequests.SecretRequests)({}),
          ManagedPolicy.layerTest(),
        ),
      ),
    );
    return Effect.gen(function* () {
      const tasks = yield* ScheduledTasks.ScheduledTaskService;
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const launched = yield* launches.launch(
        launchInput({ command: "command:switched", thread: "thread:switched" }),
      );
      const { task } = yield* tasks.upsert({
        id: ScheduledTaskId.make("scheduled-task:switched"),
        title: "Hourly check",
        prompt: "Check on the delegated workers.",
        enabled: false,
        schedule: { type: "interval", everyMs: 3_600_000 },
        projectId,
        threadId: launched.threadId,
        workspaceStrategy: { type: "root" },
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy: "agent",
        creationSource: "mcp",
      });
      yield* threads.dispatch({
        type: "thread.model-selection.set",
        commandId: CommandId.make("command:switch-selection"),
        threadId: launched.threadId,
        modelSelection: claudeModelSelection,
      });

      const result = yield* tasks.runNow({ id: task.id });
      assert.equal(reportedScheduledRunStatus(result.task), "running");
      const projection = yield* threads.getThreadProjection(launched.threadId);
      const message = projection.messages.find((item) => item.scheduledTaskId === task.id);
      const run = projection.runs.find((item) => item.id === message?.runId);
      assert.deepStrictEqual(run?.modelSelection, claudeModelSelection);
      assert.deepStrictEqual(projection.thread.modelSelection, claudeModelSelection);
      yield* completeScheduledRun(task.id, launched.threadId);
    }).pipe(
      Effect.provide(Layer.mergeAll(harness.layer, layerScheduledTasks, harness.layerOrchestrator)),
    );
  });
  runThreadLaunchServiceForkSuite({
    makeHarness,
    launchInput,
    projectId,
    otherProjectId,
    modelSelection,
  });

  it.effect("retains automation and sender attribution while a message waits in the queue", () => {
    const harness = makeHarness({ runSetup: () => Effect.never });
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const launched = yield* launches.launch(
        launchInput({
          command: "command:automation:queue",
          thread: "thread:automation:queue",
          message: "First message",
          workspace: { type: "worktree", baseRef: "main" },
        }),
      );
      const scheduledTaskId = ScheduledTaskId.make("scheduled-task:queued");
      const senderThreadId = ThreadId.make("thread:agent-sender");
      const queued = yield* threads.sendToThread({
        projectId,
        commandId: CommandId.make("command:automation:queued"),
        threadId: launched.threadId,
        messageId: MessageId.make("message:automation:queued"),
        scheduledTaskId,
        senderThreadId,
        text: "Run the audit",
        attachments: [],
        mode: "queue",
        createdBy: "agent",
        creationSource: "mcp",
      });
      assert.equal(queued.delivery, "queued");
      assert.isUndefined(queued.run.deliveryIntent);
      const projection = yield* threads.getThreadProjection(launched.threadId);
      const message = projection.messages.find((item) => item.id === queued.message.id);
      assert.equal(message?.scheduledTaskId, scheduledTaskId);
      assert.equal(message?.senderThreadId, senderThreadId);
      assert.equal(message?.text, "Run the audit");
      // A fresh send queues instead of steering, so it needs no steerable run.
      const fresh = yield* threads.sendToThread({
        projectId,
        commandId: CommandId.make("command:automation:queued-fresh"),
        threadId: launched.threadId,
        messageId: MessageId.make("message:automation:queued-fresh"),
        text: "Start over",
        attachments: [],
        mode: "steer",
        freshContext: true,
        createdBy: "agent",
        creationSource: "mcp",
      });
      assert.equal(fresh.delivery, "queued");
      assert.isTrue(fresh.run.freshContext);
      assert.isUndefined(fresh.run.deliveryIntent);
      for (const mode of ["auto", "steer"] as const) {
        const pending = yield* threads.sendToThread({
          projectId,
          commandId: CommandId.make(`command:automation:queued-${mode}`),
          threadId: launched.threadId,
          messageId: MessageId.make(`message:automation:queued-${mode}`),
          text: "Also check the docs",
          attachments: [],
          mode,
          createdBy: "agent",
          creationSource: "mcp",
        });
        assert.equal(pending.delivery, "queued");
        assert.equal(pending.run.deliveryIntent, mode);
      }
    }).pipe(Effect.provide(harness.layer));
  });

  it.effect.each([
    { prefix: "my-prefix", collision: null, expected: /^my-prefix\/[0-9a-f]{8}$/ },
    { prefix: "my-prefix", collision: "my-prefix", expected: /^my-prefix-[0-9a-f]{8}$/ },
  ])("keeps prefix '$prefix' with collision '$collision' when naming fails", (scenario) =>
    Effect.gen(function* () {
      const namingAttempted = yield* Deferred.make<void>();
      const harness = makeHarness({
        serverSettings: {
          branchNamePrefix: "global-prefix",
          projectSettingsOverrides: {
            [projectId]: { branchNamingMode: "static", branchNamePrefix: scenario.prefix },
          },
        },
        hasCommit: ({ refName }) => Effect.succeed(refName === `refs/heads/${scenario.collision}`),
        generateBranchName: () =>
          Deferred.succeed(namingAttempted, undefined).pipe(
            Effect.andThen(
              Effect.fail(
                new TextGenerationError({ operation: "generateBranchName", detail: "Unavailable" }),
              ),
            ),
          ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const launched = yield* launches.launch(
          launchInput({
            command: "prefix-launch",
            thread: "prefix-thread",
            message: "Fix the parser",
            workspace: { type: "worktree", baseRef: "main" },
          }),
        );
        const projection = yield* preparationSettled(launched.threadId);
        yield* Deferred.await(namingAttempted);
        const temporary = harness.createWorktree.mock.calls[0]?.[0]?.newRefName ?? "";
        assert.match(temporary, scenario.expected);
        assert.equal(projection.runs[0]?.status, "starting");
        assert.deepInclude(harness.renameBranch.mock.calls[0]?.[0], {
          oldBranch: temporary,
          newBranch: `${scenario.prefix}/fix-the-parser`,
        });
        assert.equal(projection.thread.branch, `${scenario.prefix}/fix-the-parser`);
        assert.isFalse(
          projection.turnItems.some(
            (item) => item.type === "error" || item.type === "system_notice",
          ),
        );
      }).pipe(Effect.provide(harness.layer));
    }),
  );

  it.effect("requires the pinned destination commit when preparing a cross-project child", () =>
    withRealGitRepo(({ directory, cwd, worktreePath, command, harness }) =>
      Effect.gen(function* () {
        yield* command(cwd, ["commit", "--allow-empty", "-m", "replacement checkout"]);
        const source = `${directory}/original`;
        yield* command(cwd, ["init", source]);
        yield* command(source, [
          "-c",
          "user.name=Test",
          "-c",
          "user.email=test@example.test",
          "commit",
          "--allow-empty",
          "-m",
          "pinned work",
        ]);
        const sha = (yield* command(source, ["rev-parse", "HEAD"])).stdout.trim();
        const test = harness();
        yield* Effect.gen(function* () {
          const projects = yield* ProjectStore.ProjectStoreV2;
          const at = otherProject.createdAt;
          yield* projects.apply({
            sequence: 1,
            eventId: EventId.make("event:destination"),
            aggregateKind: "project",
            aggregateId: otherProjectId,
            occurredAt: at,
            commandId: null,
            causationEventId: null,
            correlationId: null,
            metadata: {},
            type: "project.created",
            payload: {
              projectId: otherProjectId,
              title: "Destination",
              workspaceRoot: cwd,
              scripts: [],
              defaultModelSelection: null,
              createdAt: at,
              updatedAt: at,
            },
          });
          const launches = yield* ThreadLaunch.ThreadLaunchService;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const parent = yield* launches.launch(
            launchInput({
              command: "create-parent",
              thread: "thread:parent",
              message: "Delegate work",
            }),
          );
          const run = parent.projection.runs[0]!;
          const commandId = CommandId.make("delegate-pinned-base");
          yield* threads.dispatch({
            type: "delegated_task.request",
            commandId,
            parentThreadId: parent.threadId,
            parentRunId: run.id,
            parentNodeId: run.rootNodeId!,
            projectId: otherProjectId,
            task: "Inspect the destination",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            createdBy: "agent",
            creationSource: "mcp",
            workspaceStrategy: { type: "worktree", baseRef: sha, startFromOrigin: false },
          });
          const threadId = IdAllocator.derive.delegatedTaskThread({ commandId });
          const runId = IdAllocator.derive.run({ threadId, ordinal: 1 });
          yield* launches.prepareRun({ commandId, threadId, runId });
          assert.equal((yield* preparationSettled(threadId)).runs[0]?.status, "failed");
          assert.isFalse(yield* (yield* FileSystem.FileSystem).exists(worktreePath));

          yield* command(cwd, ["fetch", source, sha]);
          yield* launches.retryPreparation({
            commandId: CommandId.make("retry-pinned-base"),
            threadId,
            runId,
          });
          yield* threads.streamStoredEventsFrom({ threadId }).pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "run.updated" && stored.event.payload.status === "starting",
            ),
            Stream.runHead,
          );
          assert.equal((yield* command(worktreePath, ["rev-parse", "HEAD"])).stdout.trim(), sha);
        }).pipe(
          Effect.provide(
            Layer.merge(
              test.layer,
              ProjectStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
            ),
          ),
        );
      }),
    ),
  );

  it.effect.each([
    { titleRenamed: true, branch: "t3/accepted-title" },
    { titleRenamed: false, branch: "t3/resume-preparation" },
  ])(
    "schedules an accepted preparing message exactly once, from its accepted base, as $branch",
    ({ titleRenamed, branch }) =>
      Effect.gen(function* () {
        const setupEntered = yield* Deferred.make<void>();
        const allowSetup = yield* Deferred.make<void>();
        const fetched: Array<string> = [];
        const harness = makeHarness({
          generateBranchName: () =>
            Effect.fail(
              new TextGenerationError({ operation: "generateBranchName", detail: "Down" }),
            ),
          fetchWorktreeBaseCommit: ({ refName }) =>
            Effect.sync(() => {
              fetched.push(refName);
              return null;
            }),
          hasCommit: ({ refName }) => Effect.succeed(refName === "main"),
          runSetup: () =>
            Deferred.succeed(setupEntered, undefined).pipe(
              Effect.andThen(Deferred.await(allowSetup)),
              Effect.as({ status: "no-script" as const }),
            ),
        });
        yield* Effect.gen(function* () {
          const launches = yield* ThreadLaunch.ThreadLaunchService;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const input = launchInput({
            command: "command:launch:accepted-before-fork",
            thread: "thread:launch:accepted-before-fork",
            message: "Replay message",
            workspace: { type: "worktree", baseRef: "main" },
          });
          const messageId = MessageId.make("message:launch:accepted-before-fork");

          yield* threads.dispatch({
            type: "thread.create",
            commandId: input.commandId,
            threadId: input.threadId,
            projectId: input.projectId,
            title: "Accepted title",
            titleRenamed,
            modelSelection: input.modelSelection,
            runtimeMode: input.runtimeMode,
            interactionMode: input.interactionMode,
            branch: null,
            worktreePath: null,
            createdBy: input.createdBy,
            creationSource: input.creationSource,
          });
          yield* threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`${input.commandId}:initial-message`),
            threadId: input.threadId,
            messageId,
            text: "Resume preparation",
            attachments: [],
            modelSelection: input.modelSelection,
            dispatchMode: {
              type: "defer_start",
              workspaceStrategy: { type: "worktree", baseRef: "main", startFromOrigin: true },
            },
            createdBy: input.createdBy,
            creationSource: input.creationSource,
          });
          const preparing = yield* threads.getThreadProjection(input.threadId);
          assert.equal(preparing.runs[0]?.status, "preparing");

          const replay = { ...input, title: "Replay title", titleRenamed: true };
          const [first, second] = yield* Effect.all(
            [launches.launch(replay), launches.launch(replay)],
            {
              concurrency: "unbounded",
            },
          );
          yield* Deferred.await(setupEntered);
          assert.isTrue(first.resumed);
          assert.isTrue(second.resumed);
          assert.equal(harness.runSetup.mock.calls.length, 1);
          assert.deepEqual(fetched, ["main"]);
          yield* Deferred.succeed(allowSetup, undefined);
          const prepared = yield* preparationSettled(input.threadId);
          assert.equal(prepared.thread.branch, branch);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.live.each(concurrentTaskFolderUses)("cancels task folder setup with %s", (concurrent) => {
    const state: TaskFoldersTestState = {
      workspaceRoot: "/unset",
      trackedFolders: [],
      thread: null,
    };
    const layerGit = GitVcsDriver.layer.pipe(
      Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-launch-folders-" })),
      Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    );
    const layerTaskFolders = layerTaskFoldersWithGit(state).pipe(
      Layer.provide(layerGit),
      Layer.orDie,
    );
    return Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const git = yield* GitVcsDriver.GitVcsDriver;
      const run = (cwd: string, ...args: ReadonlyArray<string>) =>
        git
          .execute({ operation: "launch-test", cwd, args })
          .pipe(Effect.map((result) => result.stdout.trim()));
      // A project folder that is not a repository, holding two that are.
      const shop = yield* fileSystem.realPath(
        yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-launch-folders-" }),
      );
      const repositories = [path.join(shop, "api"), path.join(shop, "web")];
      for (const folder of repositories) {
        yield* fileSystem.makeDirectory(folder);
        yield* run(folder, "init", "-b", "main");
        yield* run(folder, "config", "user.email", "launch@example.test");
        yield* run(folder, "config", "user.name", "Launch");
        yield* fileSystem.writeFileString(path.join(folder, "README.md"), "start\n");
        yield* run(folder, "add", ".");
        yield* run(folder, "commit", "-m", "initial");
      }
      state.workspaceRoot = shop;
      state.trackedFolders = repositories.map((folder) => ({
        path: folder,
        name: path.basename(folder),
      }));
      const entered = yield* Deferred.make<void>();
      const parentId = ThreadId.make("thread:task-folder");
      const harness = makeHarness({
        taskFolders: layerTaskFolders,
        runSetup: ({ threadId }) =>
          threadId === parentId
            ? Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never))
            : Effect.succeed({ status: "no-script" }),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const taskFolders = yield* TaskFolders.TaskFolders;
        assert.isTrue(yield* launches.worktreeUsesRepositoryDefaults(projectId));
        const launched = yield* launches.launch(
          launchInput({
            command: "launch:task-folder",
            thread: parentId,
            ...(concurrent === "side chat without a run" ? {} : { message: "Start" }),
            workspace: { type: "worktree", baseRef: "HEAD", branch: "feature/launch" },
          }),
        );
        yield* Deferred.await(entered);

        const { thread, runs } = yield* threads.getThreadProjection(launched.threadId);
        if (concurrent === "side chat without a run") {
          assert.isEmpty(runs);
        } else {
          assert.equal(runs[0]?.status, "preparing");
          assert.equal(runs[0]?.workspacePreparation?.type, "worktree");
        }
        const taskFolder = yield* taskFolders.find(thread.worktreePath!);
        assert.equal(thread.worktreePath, taskFolder?.projectPath);
        assert.equal(thread.branch, "feature/launch");
        assert.sameMembers(
          taskFolder!.repositories.map((repository) => repository.repositoryPath),
          repositories,
        );
        for (const repository of taskFolder!.repositories) {
          assert.equal(
            yield* run(repository.worktreePath, "symbolic-ref", "--short", "HEAD"),
            "feature/launch",
          );
        }
        const stages = (yield* tracker.get(launched.threadId))!.stages;
        assert.deepEqual(
          stages.map((stage) => [stage.id, stage.status]),
          [
            ["fetch", "skipped"],
            ["checkout", "done"],
            ["submodules", "skipped"],
            ["setup-script", "running"],
            ["agent", "pending"],
          ],
        );
        assert.match(stages[1]?.detail ?? "", /\(2 of 2\)$/);

        if (concurrent === "independent launch") {
          const checkoutPath = taskFolder!.repositories[0]!.worktreePath;
          const sentinel = path.join(checkoutPath, "sentinel.txt");
          const shared = yield* launches.launch(
            launchInput({
              command: "launch:existing-checkout",
              thread: "thread:existing-checkout",
              workspace: { type: "existing_worktree", worktreePath: checkoutPath },
            }),
          );
          assert.equal(shared.projection.thread.worktreePath, checkoutPath);
          yield* fileSystem.writeFileString(sentinel, "edit");
          assert.isTrue(yield* tracker.cancel(launched.threadId));
          assert.equal(yield* fileSystem.readFileString(sentinel), "edit");
          assert.equal((yield* taskFolders.find(taskFolder!.root))?.root, taskFolder!.root);
          assert.equal(
            (yield* threads.getThreadProjection(launched.threadId)).thread.worktreePath,
            taskFolder!.projectPath,
          );
          const sideChatId = yield* forkSideChat(threads, launched.threadId, "after-cancellation");
          assert.equal(
            (yield* threads.getThreadProjection(sideChatId)).thread.worktreePath,
            taskFolder!.projectPath,
          );
          return;
        }
        const refused = yield* forkSideChat(threads, launched.threadId, "during-setup").pipe(
          Effect.flip,
        );
        assert.equal(refused._tag, "OrchestratorDispatchError");
        assert.isTrue(yield* tracker.cancel(launched.threadId));

        assert.isNull((yield* threads.getThreadProjection(launched.threadId)).thread.worktreePath);
        assert.isNull(yield* taskFolders.find(taskFolder!.root));
        assert.isFalse(yield* fileSystem.exists(taskFolder!.root));
        for (const folder of repositories) {
          assert.equal(yield* run(folder, "branch", "--list", "feature/launch"), "");
          assert.notInclude(
            yield* run(folder, "worktree", "list", "--porcelain"),
            taskFolder!.root,
          );
        }
      }).pipe(Effect.provide(harness.layer));
    }).pipe(Effect.provide(layerGit), Effect.scoped);
  });

  it.effect("tells the thread when its worktree branch could not be renamed", () =>
    Effect.gen(function* () {
      const harness = makeHarness({
        serverSettings: { branchNamingMode: "custom", branchNameInstructions: "Use ABC-<n>." },
        generateBranchName: () =>
          Effect.fail(
            new TextGenerationError({
              operation: "generateBranchName",
              detail: "Failed to spawn Codex CLI process",
            }),
          ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const launched = yield* launches.launch(
          launchInput({
            command: "launch:rename-fails",
            thread: "thread:rename-fails",
            message: "Start",
            workspace: { type: "worktree", baseRef: "main" },
          }),
        );
        yield* tracker.stream({ threadId: launched.threadId }).pipe(
          Stream.filter((snapshot) => snapshot?.phase === "done"),
          Stream.runHead,
        );
        const projection = yield* threads.getThreadProjection(launched.threadId);
        const notice = projection.turnItems.find((item) => item.type === "system_notice");
        assert.equal(
          notice?.type === "system_notice" ? notice.runId : null,
          projection.runs[0]?.id,
        );
        assert.include(
          notice?.type === "system_notice" ? notice.message : "",
          `stays ${projection.thread.branch}. Text generation failed in generateBranchName: Failed to spawn Codex CLI process`,
        );
      }).pipe(Effect.provide(harness.layer));
    }),
  );

  it.effect("names the branch from the request when branch naming hangs", () =>
    Effect.gen(function* () {
      const branchNameStarted = yield* Deferred.make<void>();
      const branchNameInterrupted = yield* Deferred.make<void>();
      const harness = makeHarness({
        // A rate-limited provider retries until the CLI's own timeout, minutes later.
        generateBranchName: (input) =>
          Deferred.succeed(branchNameStarted, undefined).pipe(
            Effect.andThen(Effect.never),
            Effect.onInterrupt(() => Deferred.succeed(branchNameInterrupted, undefined)),
            TextGenerationOperations.timeoutResponse({
              operation: "generateBranchName",
              responseTimeout: input.responseTimeout,
            }),
          ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const launched = yield* launches.launch(
          launchInput({
            command: "launch:rename-hangs",
            thread: "thread:rename-hangs",
            message: "[from: coordinator | role: owner]\nFix the parser",
            workspace: { type: "worktree", baseRef: "main" },
          }),
        );
        yield* Deferred.await(branchNameStarted);
        // The timeout starts once the checkout exists; the setup stage follows it.
        yield* tracker.stream({ threadId: launched.threadId }).pipe(
          Stream.filter(
            (snapshot) =>
              snapshot?.stages.some(
                (stage) => stage.id === "setup-script" && stage.status !== "pending",
              ) === true,
          ),
          Stream.runHead,
        );
        yield* TestClock.adjust("20 seconds");
        yield* tracker.stream({ threadId: launched.threadId }).pipe(
          Stream.filter((snapshot) => snapshot?.phase === "done"),
          Stream.runHead,
        );
        yield* Deferred.await(branchNameInterrupted);
        assert.equal(harness.renameBranch.mock.calls[0]?.[0]?.newBranch, "t3/fix-the-parser");
        assert.isUndefined(harness.renameBranch.mock.calls[0]?.[0]?.exactName);
        const projection = yield* threads.getThreadProjection(launched.threadId);
        assert.equal(projection.thread.branch, "t3/fix-the-parser");
        assert.isFalse(projection.turnItems.some((item) => item.type === "system_notice"));
      }).pipe(Effect.provide(harness.layer));
    }),
  );
});
