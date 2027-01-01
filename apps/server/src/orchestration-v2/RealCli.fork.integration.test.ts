/**
 * T3's real adapters driving the installed Claude and Codex CLIs against a local mock API.
 *
 * Replay fixtures cannot notice a CLI that starts to read a steer, a queued message or a
 * compaction differently. These tests can, and need no account and no
 * outside access.
 */
// oxlint-disable effecttsgo/node-builtin-import -- vitest needs to know before the tests are collected whether a CLI is installed.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ClaudeSettings, CodexSettings } from "@t3tools/contracts/settings";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveCommandPath } from "@t3tools/shared/shell";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import {
  makeProviderMockApi,
  MOCK_API_KEY,
  MOCK_SUMMARY,
  mockAnswer,
  mockPrompt,
  type ProviderMockApi,
} from "../../testkit/ProviderMockApi.fork.ts";
import {
  runOrchestratorV2Scenario,
  type OrchestratorV2ScenarioStep,
} from "../../testkit/OrchestratorScenario.ts";
import { makeTurnItem, turnItemUpdatedEvent } from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerConfig from "../config.ts";
import * as PortScanner from "../preview/PortScanner.ts";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ClaudeKeepWarm from "../provider/ClaudeKeepWarm.fork.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ClaudeAdapter from "./Adapters/ClaudeAdapter.ts";
import * as CodexAdapter from "./Adapters/CodexAdapter.ts";
import {
  CODEX_DEFAULT_INSTANCE_ID,
  layerAppServerClientFactory,
} from "./Adapters/CodexAdapterSupport.ts";
import { codexHoldKey, DELEGATED_HOLD_PREFIX } from "./CodexHoldNotice.fork.ts";
import { seedRestartCancelledChild } from "./DelegatedCompletionDelivery.fork.testkit.ts";
import * as EventSink from "./EventSink.ts";
import { summarizedHistory } from "./CompactionSummary.fork.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";

const clis = {
  claude: { instanceId: ClaudeAdapter.CLAUDE_DEFAULT_INSTANCE_ID, model: "claude-haiku-5-5" },
  codex: { instanceId: CODEX_DEFAULT_INSTANCE_ID, model: "gpt-astra" },
} as const;
type Cli = keyof typeof clis;

const hostEnvironment = HostProcess.Environment.defaultValue();
/** Set by the hosted fork checks, which install both CLIs, so a missing one fails there. */
const required = hostEnvironment.T3CODE_REQUIRE_PROVIDER_CLIS === "1";
const skipReason = (cli: Cli) => {
  // Claude needs T3's packaged process helper there, which a source checkout does not have.
  if (HostProcess.Platform.defaultValue() === "win32") return "does not run on Windows";
  const installed = (hostEnvironment.PATH ?? "")
    .split(NodePath.delimiter)
    .some((directory) => NodeFS.existsSync(NodePath.join(directory, cli)));
  return installed || required ? undefined : `${cli} is not installed`;
};

const decodeClaudeSettings = Schema.decodeSync(ClaudeSettings);
const decodeCodexSettings = Schema.decodeSync(CodexSettings);

const instanceEnvironment = (values: Readonly<Record<string, string>>) =>
  Object.entries(values).map(([name, value]) => ({ name, value, sensitive: false }));

const layerAdapterServices = Layer.mergeAll(
  Layer.effect(ServerConfig.ServerConfig, ProviderReplayHarness.makeReplayServerConfig("real-cli")),
  Layer.succeed(
    ProviderEventLoggers.ProviderEventLoggers,
    ProviderEventLoggers.NoOpProviderEventLoggers,
  ),
  ServerSettings.layerTest(),
  IdAllocator.layer,
  PortScanner.layerTest,
  ProviderInstallationGate.layer,
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)), Layer.orDie);

const makeRegistryLayer = Effect.fnUntraced(function* (
  cli: Cli,
  binaryPath: string,
  mock: ProviderMockApi,
  home: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const cliHome = path.join(home, `.${cli}`);
  yield* fs.makeDirectory(cliHome);
  if (cli === "claude") {
    return ProviderAdapterRegistry.layerFromAdaptersEffect(
      ClaudeAdapter.createClaudeAdapter(
        {
          instanceId: clis.claude.instanceId,
          displayName: undefined,
          enabled: true,
          config: decodeClaudeSettings({ binaryPath, homePath: cliHome }),
          environment: instanceEnvironment({
            ANTHROPIC_BASE_URL: mock.url,
            ANTHROPIC_API_KEY: MOCK_API_KEY,
            // Without these Claude Code reports usage and looks for updates.
            CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
            DISABLE_AUTOUPDATER: "1",
          }),
        },
        {},
      ).pipe(Effect.map((adapter) => [adapter])),
    ).pipe(
      Layer.provide(ClaudeAdapter.layerQueryRunner),
      Layer.provide(layerAdapterServices),
      // Idle compaction through a custom endpoint asks this first; the mock has no control API.
      Layer.provide(
        Layer.succeed(ClaudeKeepWarm.ClaudeKeepWarm, {
          ...ClaudeKeepWarm.ClaudeKeepWarm.defaultValue(),
          idleCompactionSupport: () => Effect.succeed("marker"),
        }),
      ),
    );
  }
  yield* fs.writeFileString(
    path.join(cliHome, "config.toml"),
    // Codex fetches its plugin catalogue from GitHub unless plugins are off.
    `model_provider = "mock"
check_for_update_on_startup = false
features.plugins = false
features.statsig_gates = false
analytics.enabled = false

[model_providers.mock]
name = "Mock"
base_url = "${mock.url}/v1"
wire_api = "responses"
supports_websockets = false
request_max_retries = 0
stream_max_retries = 0
`,
  );
  return ProviderAdapterRegistry.layerFromAdaptersEffect(
    CodexAdapter.createCodexAdapter({
      instanceId: clis.codex.instanceId,
      displayName: undefined,
      enabled: true,
      config: decodeCodexSettings({ binaryPath, homePath: cliHome }),
      environment: [],
    }).pipe(Effect.map((adapter) => [adapter])),
  ).pipe(Layer.provide(layerAppServerClientFactory), Layer.provide(layerAdapterServices));
});

/** Drives one thread the way a client does. */
const makeThread = Effect.fnUntraced(function* (cli: Cli) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const threadId = ThreadId.make(`thread:real-${cli}`);
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create"),
    threadId,
    projectId: ProjectId.make("project:real-cli"),
    title: "Real CLI",
    modelSelection: clis[cli],
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  const run = (step: OrchestratorV2ScenarioStep) =>
    runOrchestratorV2Scenario({
      name: `real-${cli}`,
      commands: [],
      steps: [step],
      projectionThreadIds: [threadId],
    }).pipe(Effect.map(({ projections }) => projections.get(threadId)!));
  return {
    send: (
      name: string,
      options: Partial<Extract<OrchestrationV2Command, { type: "message.dispatch" }>> = {},
    ) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`send:${name}`),
        threadId,
        messageId: MessageId.make(`message:${name}`),
        text: mockPrompt(name),
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
        ...options,
      }),
    steerable: Effect.gen(function* () {
      const runId = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!.id;
      yield* run({ type: "await_run_steerable", threadId, runId });
      return runId;
    }),
    idle: run({ type: "await_thread_idle", threadId }),
    /** Also waits for a run that T3 has not created yet, such as a wake. */
    completed: (ordinal: number) =>
      run({
        type: "await_run_status",
        threadId,
        runId: RunId.make(`run:thread:${encodeURIComponent(threadId)}:ordinal:${ordinal}`),
        status: "completed",
      }),
  };
});

const withRealCli = <E>(
  cli: Cli,
  test: (input: {
    readonly mock: ProviderMockApi;
    readonly home: string;
    readonly thread: Effect.Success<ReturnType<typeof makeThread>>;
  }) => Effect.Effect<
    void,
    E,
    | EventSink.EventSinkV2
    | ProjectionStoreV2
    | Orchestrator.OrchestratorV2
    | ProviderSessionManager.ProviderSessionManagerV2
    | FileSystem.FileSystem
  >,
  options: Parameters<typeof ProviderReplayHarness.layerWithRegistry>[2] = {},
) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const host = yield* HostProcess.Environment;
    const binaryPath = yield* resolveCommandPath(cli);
    if (binaryPath === null) return yield* Effect.die(new Error(`${cli} is not installed`));

    const mock = yield* makeProviderMockApi;
    const home = yield* fs.makeTempDirectoryScoped({ prefix: `t3-real-${cli}-` });
    // PATH is all a CLI inherits. The test's own environment can name a real account or proxy.
    const environment: NodeJS.ProcessEnv = {
      PATH: host.PATH,
      HOME: home,
      TMPDIR: home,
      HTTP_PROXY: mock.url,
      HTTPS_PROXY: mock.url,
      ALL_PROXY: mock.url,
      NO_PROXY: "127.0.0.1",
    };
    yield* Effect.gen(function* () {
      const registry = yield* makeRegistryLayer(cli, binaryPath, mock, home);
      yield* Effect.gen(function* () {
        yield* test({ mock, home, thread: yield* makeThread(cli) });
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry({ name: `real-${cli}` }, registry, options),
        ),
      );
    }).pipe(
      Effect.provideService(HostProcess.Environment, environment),
      Effect.provideService(HostProcess.HomeDirectory, home),
      // Also after a failure: a refused request can be why a CLI stalled.
      Effect.ensuring(
        Effect.sync(() => assert.deepEqual(mock.violations, [], "requests outside the mock")),
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer));

it.live.skipIf(skipReason("codex") !== undefined)(
  "delivers waiting Codex steers once in prompt order",
  () =>
    withRealCli("codex", ({ mock, thread }) =>
      Effect.gen(function* () {
        yield* thread.send("batch", { dispatchMode: { type: "defer_start" } });
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projection = yield* orchestrator.getThreadProjection(
          ThreadId.make("thread:real-codex"),
        );
        const targetRunId = projection.runs[0]!.id;
        const bodies = ["ONE", "TWO", "THREE"].map((name) => name + " payload".repeat(100));
        for (const text of bodies) {
          yield* thread.send(text.slice(0, text.indexOf(" ")), {
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("worker"),
            dispatchMode: { type: "steer_active", targetRunId },
            text,
          });
        }
        yield* orchestrator.dispatch({
          type: "prepared-run.release",
          commandId: CommandId.make("release"),
          threadId: projection.thread.id,
          runId: targetRunId,
        });
        yield* thread.idle;
        assert.lengthOf(mock.requests, 1);
        const conversation = mock.requests[0]!.conversation;
        let previous = -1;
        for (const body of bodies) {
          assert.lengthOf(conversation.split(body), 2);
          assert.isAbove(conversation.indexOf(body), previous);
          previous = conversation.indexOf(body);
        }
      }),
    ),
);

it.live.skipIf(skipReason("codex") !== undefined)(
  "delivers attached agent text once across a Codex restart and compaction",
  () =>
    withRealCli("codex", ({ mock, thread }) =>
      Effect.gen(function* () {
        yield* thread.send("before");
        yield* thread.idle;
        for (const name of ["direct", "resumed", "compacted"]) {
          if (name === "resumed") {
            const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
            yield* sessions.closeInstance(clis.codex.instanceId);
          }
          const first = mockPrompt(name);
          const last = `end-of-${name}`;
          yield* thread.send(name, {
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("worker"),
            ...(name === "compacted" ? { compactFirst: true } : {}),
            text: first + " 界🌍".repeat(700) + last,
          });
          yield* thread.idle;
          const conversation = mock.requests.at(-1)!.conversation;
          assert.include(conversation, "attached above as t3_message_");
          if (name === "compacted") {
            for (const earlier of ["direct", "resumed"]) {
              assert.include(
                conversation,
                JSON.stringify(
                  `t3_thread_read {"threadId":"thread:real-codex","itemId":"turn-item:message:message%3A${earlier}"`,
                ).slice(1, -1),
              );
            }
          }
          for (const marker of [first, last])
            assert.lengthOf(conversation.split(marker), 2, marker);
        }
      }),
    ),
);

it.live.skipIf(skipReason("codex") !== undefined)(
  "injects a large summary as one historical assistant item before the next prompt",
  () =>
    withRealCli("codex", ({ mock, thread }) =>
      Effect.gen(function* () {
        yield* thread.send("before");
        const projection = yield* thread.idle;
        const providerThread = projection.providerThreads.at(-1)!;
        const session = Option.getOrThrow(
          yield* (yield* ProviderSessionManager.ProviderSessionManagerV2).get(
            providerThread.providerSessionId!,
          ),
        );
        const text = "summary start " + "界😀".repeat(14000) + " summary end";
        assert.isTrue(
          yield* session.injectHistory!({
            providerThread,
            context: "Historical context",
            messages: [
              {
                kind: "compaction",
                role: "assistant",
                text,
                itemId: projection.turnItems[0]!.id,
                threadId: projection.thread.id,
                providerThreadId: providerThread.id,
                runId: projection.runs[0]!.id,
                status: "completed",
              },
              {
                kind: "user_message",
                role: "user",
                latestHuman: true,
                sourceKind: "steer",
                text: "Use green",
                itemId: TurnItemId.make("correction"),
                threadId: projection.thread.id,
                providerThreadId: providerThread.id,
                runId: projection.runs[0]!.id,
                status: "completed",
              },
            ],
          }),
        );
        yield* thread.send("after");
        yield* thread.idle;
        assert.isTrue(mock.requests.at(-1)?.conversation.includes(text));
        assert.include(mock.requests.at(-1)!.conversation, "latest human input");
        assert.deepEqual(
          mock.requests.map((request) => request.prompt),
          ["before", "after"],
        );
      }),
    ),
);

it.live.skipIf(skipReason("codex") !== undefined)(
  "hands off an openai conversation to cliproxy without prompting the saved route again",
  () =>
    withRealCli(
      "codex",
      ({ home, mock, thread }) =>
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const old = yield* makeProviderMockApi;
          const config = NodePath.join(home, ".codex", "config.toml");
          const common = (yield* fs.readFileString(config))
            .replace('model_provider = "mock"', `openai_base_url = "${old.url}/v1"`)
            .replace("[model_providers.mock]", "[model_providers.cliproxy]");
          yield* fs.writeFileString(config, common);
          yield* fs.writeFileString(
            NodePath.join(home, ".codex", "auth.json"),
            JSON.stringify({ OPENAI_API_KEY: MOCK_API_KEY }),
          );
          yield* thread.send("before");
          const before = yield* thread.idle;
          assert.include(before.messages.at(-1)?.text, mockAnswer("before"));
          yield* sessions.closeInstance(clis.codex.instanceId);
          yield* fs.writeFileString(config, `model_provider = "cliproxy"\n${common}`);
          yield* thread.send("after");
          const after = yield* thread.idle;
          assert.deepEqual(
            old.requests.map((request) => request.prompt),
            ["before"],
          );
          assert.deepEqual(old.violations, []);
          assert.deepEqual(
            mock.requests.map((request) => request.prompt),
            ["after"],
          );
          assert.include(mock.requests[0]?.conversation, mockAnswer("before"));
          assert.include(after.messages.at(-1)?.text, mockAnswer("after"));
          assert.notEqual(
            after.providerThreads.at(-1)?.nativeThreadRef?.nativeId,
            before.providerThreads.at(-1)?.nativeThreadRef?.nativeId,
          );
        }).pipe(Effect.scoped),
      // Keep the built-in provider's name on the first turn, without a synthetic header provider.
      { settings: { codexPlanUsageOnly: false } },
    ),
);

describe.each(["claude", "codex"] as const)("the real %s CLI", (cli) => {
  const skipped = skipReason(cli);
  const test = it.live.skipIf(skipped !== undefined);
  const name = (title: string) =>
    skipped === undefined ? title : `${title} (skipped: ${skipped})`;

  test(name("keeps a short delegated wait out of an intervening prompt"), () =>
    withRealCli(cli, ({ mock, thread }) =>
      Effect.gen(function* () {
        yield* thread.send("before");
        const parent = yield* thread.idle;
        const run = parent.runs[0]!;
        const now = yield* DateTime.now;
        const { taskId, childThreadId, childRunId } = yield* seedRestartCancelledChild({
          parentThreadId: parent.thread.id,
          projectId: parent.thread.projectId,
          parentRunId: run.id,
          rootNodeId: run.rootNodeId!,
          name: "waiting-child",
          completionWake: "always",
          continuationPending: false,
          runStatus: "running",
          now,
        });
        const engine = yield* Orchestrator.OrchestratorV2;
        const child = yield* engine.getThreadProjection(childThreadId);
        const hold = {
          token: EventId.make("event:hold"),
          reason: "paused" as const,
          resetAt: null,
        };
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              type: "run.updated",
              id: hold.token,
              threadId: childThreadId,
              runId: childRunId,
              occurredAt: now,
              payload: { ...child.runs[0]!, codexUsageHold: hold },
            },
          ],
        });
        const messageId = MessageId.make(DELEGATED_HOLD_PREFIX + codexHoldKey(childRunId, hold));
        yield* thread.send("wait", {
          messageId,
          createdBy: "agent",
          creationSource: "server",
          inboxOnly: true,
          inboxFlushAt: DateTime.add(yield* DateTime.now, { minutes: 15 }),
          notification: {
            source: { kind: "delegated_task", taskIds: [taskId], childThreadId },
            outcome: "updated",
            summary: "Waiting on quota",
          },
        });
        const queued = yield* engine.getThreadProjection(parent.thread.id);
        const notice = queued.runs.find((r) => r.userMessageId === messageId);
        assert.equal(notice?.status, "queued");
        assert.isTrue(notice?.inboxOnly);
        yield* thread.send("work");
        const { runs } = yield* thread.completed(3);
        assert.equal(runs.find((r) => r.userMessageId === messageId)?.status, "queued");
        assert.equal(runs.find((r) => r.userMessageId === "message:work")?.status, "completed");
        const request = mock.requests.find((r) => r.prompt === "work");
        assert.isDefined(request);
        assert.notInclude(request.conversation, mockPrompt("wait"));
      }),
    ),
  );

  test(name("reads a steer inside the running turn"), () =>
    withRealCli(cli, ({ mock, thread }) =>
      Effect.gen(function* () {
        const work = mock.hold("work");
        yield* thread.send("work");
        yield* work.arrived;
        const targetRunId = yield* thread.steerable;
        yield* thread.send("steer", { dispatchMode: { type: "steer_active", targetRunId } });
        work.release();
        const { runs, providerTurns, messages } = yield* thread.idle;
        assert.deepEqual(
          runs.map((run) => run.status),
          ["completed"],
        );
        assert.lengthOf(providerTurns, 1);
        assert.include(messages.at(-1)?.text, mockAnswer("steer"));
        // Claude reads a steer with the next tool result; Codex drops its open request for one with
        // the steer. Neither waits until the first message is answered.
        const read = mock.requests.find((request) => request.prompt === "steer")?.conversation;
        assert.include(read, mockPrompt("work"));
        assert.notInclude(read, mockAnswer("work"));
      }),
    ),
  );

  test(name("answers two queued messages one after the other"), () =>
    withRealCli(cli, ({ mock, thread }) =>
      Effect.gen(function* () {
        const first = mock.hold("first");
        yield* thread.send("first");
        yield* first.arrived;
        yield* thread.send("second");
        yield* thread.send("third");
        first.release();
        const { runs } = yield* thread.idle;
        assert.deepEqual(
          runs.map((run) => run.status),
          ["completed", "completed", "completed"],
        );
        assert.deepEqual(
          mock.requests.map((request) => request.prompt),
          ["first", "second", "third"],
        );
        assert.include(mock.requests.at(-1)?.conversation, mockAnswer("second"));
      }),
    ),
  );

  test(name("sends a message after a compaction with only the summary"), () =>
    withRealCli(cli, ({ mock, thread }) =>
      Effect.gen(function* () {
        yield* thread.send("before");
        yield* thread.idle;
        yield* thread.send("after", { compactFirst: true });
        const projection = yield* thread.idle;
        if (cli === "claude") {
          const history = yield* (yield* ProjectionStoreV2).getProviderSwitchHistory(
            projection.thread.id,
            projection.runs.map((run) => run.id),
            { excludeSideSessions: [] },
          );
          assert.isTrue(
            summarizedHistory(history, "full_thread_summary")?.first.text.includes(MOCK_SUMMARY),
          );
          assert.isFalse(JSON.stringify(projection.turnItems).includes(MOCK_SUMMARY));
        }
        assert.deepEqual(
          mock.requests.map((request) => request.prompt),
          ["before", "compaction", "after"],
        );
        const after = mock.requests.at(-1)?.conversation;
        assert.include(after, MOCK_SUMMARY);
        assert.notInclude(after, mockAnswer("before"));
      }),
    ),
  );

  test(name("sends a message with the full history when its compaction fails"), () =>
    withRealCli(cli, ({ mock, thread }) =>
      Effect.gen(function* () {
        mock.fail("compaction");
        yield* thread.send("before");
        yield* thread.idle;
        yield* thread.send("after", { compactFirst: true });
        const { messages } = yield* thread.idle;
        assert.include(messages.at(-1)?.text, mockAnswer("after"));
        assert.isTrue(mock.requests.some((request) => request.prompt === "compaction"));
        assert.include(mock.requests.at(-1)?.conversation, mockAnswer("before"));
      }),
    ),
  );

  // Codex has no idle compaction, and its background commands do not wake it.
  if (cli !== "claude") return;
  test(name("sends one outage continuation before the next prompt"), () =>
    withRealCli(cli, ({ mock, thread }) =>
      Effect.gen(function* () {
        yield* thread.send("before");
        const {
          thread: { id: threadId },
          runs,
        } = yield* thread.idle;
        const run = runs[0]!;
        const now = yield* DateTime.now;
        // Keep a real Claude session, but inject the terminal failure so the SDK
        // never has to exhaust its network retries against the mock.
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            turnItemUpdatedEvent(
              "offline",
              makeTurnItem(threadId, TurnItemId.make("offline"), now, {
                type: "error",
                runId: run.id,
                nodeId: run.rootNodeId,
                providerThreadId: run.providerThreadId,
                status: "failed",
                failure: {
                  class: "transport_error",
                  code: "offline",
                  message: "offline",
                  retryable: true,
                },
              }),
            ),
            {
              type: "run.updated",
              id: EventId.make("failed"),
              threadId,
              runId: run.id,
              occurredAt: now,
              payload: { ...run, status: "failed", completedAt: now },
            },
          ],
        });
        const engine = yield* Orchestrator.OrchestratorV2;
        const resume = engine.resumeAfterOutage({
          threadId,
          runId: run.id,
          messageId: MessageId.make(`outage-resume:${threadId}:${run.id}`),
        });
        assert.equal(yield* resume, "resumed");
        assert.equal(yield* resume, "skipped");
        yield* thread.send("after");
        yield* thread.idle;
        assert.lengthOf(mock.requests, 3);
        assert.include(mock.requests[1]?.conversation, "Continue where you left off.");
        assert.equal(mock.requests[2]?.prompt, "after");
      }),
    ),
  );

  // regression: on 2026-12-24 idle compactions were refused while a command ran, and the next
  // turns wrote up to 428k tokens to the cache again.
  test(name("compacts an idle thread and still wakes it when its background command ends"), () =>
    withRealCli(cli, ({ mock, home, thread }) =>
      Effect.gen(function* () {
        const finished = NodePath.join(home, "finished");
        mock.runInBackground("before", `until [ -e '${finished}' ]; do sleep 0.1; done`);
        const wake = mock.hold("wake");
        yield* thread.send("before");
        yield* thread.idle;
        yield* thread.send("compact", {
          text: "/compact",
          idleCompaction: "beforeCacheExpires",
          dispatchMode: { type: "start_immediately" },
          createdBy: "agent",
          creationSource: "server",
        });
        yield* thread.idle;
        assert.deepEqual(
          mock.requests.map((request) => request.prompt),
          ["before", "before", "compaction"],
        );

        NodeFS.writeFileSync(finished, "");
        yield* wake.arrived;
        wake.release();
        const { messages } = yield* thread.completed(3);
        // The list puts a wake's own message behind its answer.
        assert.include(
          messages.map((message) => message.text),
          mockAnswer("wake"),
        );
        assert.include(mock.requests.at(-1)?.conversation, MOCK_SUMMARY);
      }),
    ),
  );
});
