// oxlint-disable effecttsgo/node-builtin-import -- the hook is a real file on disk.
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import * as NodeWorkerThreads from "node:worker_threads";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import type { AgentWork } from "@t3tools/contracts/agentWork.fork";
import { EventId, MessageId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import type * as PlatformError from "effect/PlatformError";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as MessageSearch from "../orchestration-v2/MessageSearch.fork.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ServerSettings from "../serverSettings.ts";
import { layerNoSources } from "../usage/UsageLimitSources.fork.testkit.ts";
import { AgentWorkHook, type AgentWorkQuestion } from "./agentWork.fork.ts";
import * as AgentWorkHookLive from "./AgentWorkHook.fork.ts";

const instanceId = ProviderInstanceId.make("antigravity");
const projectId = ProjectId.make("project:1");
const threadId = ThreadId.make("thread:person");
const personQuote = "please have Neon check this plan";
const serverQuote = "go on with the review by Neon";

const question: AgentWorkQuestion = {
  trigger: "agent",
  projectId,
  thread: { id: null, title: "Check the plan", isNew: true },
  modelSelection: { instanceId, model: "gemini-4-neon" },
  accountChoice: null,
  messages: [{}],
  replaceableIn: "full-access",
};

/** A thread with a message a person typed and one that T3 wrote in the person's name. */
const layerMessages = Layer.effectDiscard(
  Effect.gen(function* () {
    const projects = yield* ProjectStore.ProjectStoreV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const occurredAt = DateTime.formatIso(now);
    yield* projects.apply({
      sequence: 0,
      eventId: EventId.make("event:project"),
      aggregateKind: "project",
      aggregateId: projectId,
      occurredAt,
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      type: "project.created",
      payload: {
        projectId,
        title: "Project",
        workspaceRoot: "/work/project",
        defaultModelSelection: null,
        scripts: [],
        createdAt: occurredAt,
        updatedAt: occurredAt,
      },
    });
    const event = { threadId, providerInstanceId: instanceId, occurredAt: now };
    yield* projections.apply({
      ...event,
      id: EventId.make("event:thread"),
      type: "thread.created",
      payload: {
        createdBy: "user",
        creationSource: "web",
        id: threadId,
        projectId,
        title: "Thread",
        providerInstanceId: instanceId,
        modelSelection: { instanceId, model: "gemini-4-neon" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        linkedPullRequest: null,
        branchPullRequest: null,
        activeProviderThreadId: null,
        lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
        archivedAt: null,
        settledOverride: null,
        settledAt: null,
        lastVisitedAt: null,
        deletedAt: null,
      },
    });
    const messages = [
      {
        creationSource: "web",
        text: `Fix the tests, then ${personQuote}. Thanks! deploy staging not production`,
      },
      { creationSource: "server", text: `Now ${serverQuote}.` },
    ] as const;
    for (const message of messages) {
      yield* projections.apply({
        ...event,
        id: EventId.make(`event:${message.creationSource}`),
        type: "message.updated",
        payload: {
          ...message,
          createdBy: "user",
          id: MessageId.make(`message:${message.creationSource}`),
          threadId,
          runId: null,
          nodeId: null,
          role: "user",
          attachments: [],
          streaming: false,
          createdAt: now,
          updatedAt: now,
        },
      });
    }
  }),
).pipe(
  Layer.provideMerge(
    Layer.mergeAll(MessageSearch.layer, ProjectionStore.layer, ProjectStore.layer),
  ),
  Layer.provide(NodeCrypto.layerDigest),
  Layer.provide(SqlitePersistence.layerMemory),
);

const providerInstances = { [instanceId]: { driver: "antigravity" as never, enabled: true } };

const layerTestSettings = (path: string) =>
  ServerSettings.layerTest({ agentWorkHook: path, providerInstances }).pipe(Layer.orDie);

/** The live settings on a stored file, with a secret store that can read nothing. */
const layerLockedSettings = (
  save: (
    settingsPath: string,
  ) => Effect.Effect<void, PlatformError.PlatformError, FileSystem.FileSystem>,
) =>
  Layer.mergeAll(
    ServerSettings.layer,
    Layer.effectDiscard(
      Effect.gen(function* () {
        yield* save((yield* ServerConfig.ServerConfig).settingsPath);
      }),
    ),
  ).pipe(
    Layer.provide(
      Layer.effect(
        ServerSecretStore.ServerSecretStore,
        Effect.map(ServerSecretStore.ServerSecretStore, (store) => ({
          ...store,
          get: (resource: string) =>
            Effect.fail(new ServerSecretStore.SecretStoreReadError({ resource, cause: "locked" })),
        })),
      ).pipe(Layer.provide(ServerSecretStore.layer)),
    ),
    Layer.provide(ManagedPolicy.layerTest()),
    Layer.provide(Layer.fresh(SqlitePersistence.layerMemory)),
    Layer.provide(
      Layer.fresh(ServerConfig.layerTest(process.cwd(), { prefix: "t3code-work-hook-test-" })),
    ),
    Layer.provide([NodeServices.layer, NodeCrypto.layer]),
    Layer.orDie,
  );

/** The live hook over one Antigravity account with this much of its weekly quota used. */
const layerHook = (
  path: string,
  usedPercent = 10,
  resetsInHours = 72,
  layerSettings: Layer.Layer<ServerSettings.ServerSettingsService> = layerTestSettings(path),
) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const provider = {
        instanceId,
        driver: "antigravity",
        enabled: true,
        installed: true,
        auth: {},
        models: [
          { slug: "gemini-4-neon", name: "Gemini 4 Neon", capabilities: null },
          { slug: "gemini-4-flash", name: "Gemini 4 Flash", capabilities: null },
        ],
        supportedRuntimeModes: ["full-access"],
        usageLimits: {
          checkedAt: DateTime.formatIso(now),
          windows: [
            {
              id: "gemini-weekly",
              kind: "weekly",
              label: "Gemini · Weekly",
              usedPercent,
              resetsAt: DateTime.formatIso(DateTime.add(now, { hours: resetsInHours })),
            },
          ],
        },
      } as unknown as ServerProvider;
      return AgentWorkHookLive.layer.pipe(
        Layer.provide([
          ProviderRegistryMock.layer([provider]),
          layerNoSources,
          layerSettings,
          layerMessages,
          NodeServices.layer,
        ]),
      );
    }),
  );

const writeHook = (source: string) =>
  Effect.promise(async () => {
    const folder = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-work-hook-"));
    const path = NodePath.join(folder, "hook.mjs");
    await NodeFSP.writeFile(path, source);
    return path;
  });

const ask = (changes: Partial<AgentWorkQuestion> = {}) =>
  Effect.gen(function* () {
    return yield* (yield* AgentWorkHook).ask({ ...question, ...changes });
  });

describe("AgentWorkHook", () => {
  it.live.each([
    ["nothing", "undefined", {}],
    ["true", "true", {}],
    ["false", "false", { refusal: expect.stringContaining("gave no reason") }],
    [
      "a refusal",
      '{ allow: false, reason: "Keep it." }',
      { refusal: "The user's work hook refused this on gemini-4-neon: Keep it." },
    ],
    [
      "another model",
      '{ model: "gemini-4-flash" }',
      { modelSelection: { instanceId, model: "gemini-4-flash" } },
    ],
    ["the same model", '{ model: "gemini-4-neon" }', {}],
    [
      "other options for the same model",
      '{ model: { model: "gemini-4-neon", options: { effort: "low" } } }',
      {
        modelSelection: {
          instanceId,
          model: "gemini-4-neon",
          options: [{ id: "effort", value: "low" }],
        },
      },
    ],
    ["an unknown model", '{ model: "gone" }', { problem: expect.stringContaining('"gone"') }],
    ["a number", "7", { problem: expect.stringContaining("must return") }],
    ["a function", "() => {}", { problem: expect.stringContaining("could not be cloned") }],
  ])("takes %s as an answer", ([, answer, verdict]) =>
    Effect.gen(function* () {
      const path = yield* writeHook(`export default () => (${answer});`);
      expect(yield* ask().pipe(Effect.provide(layerHook(path)))).toEqual(verdict);
    }),
  );

  it.live("names the other model in a refusal when the chosen one cannot be replaced", () =>
    Effect.gen(function* () {
      const path = yield* writeHook(
        'export default () => ({ model: "gemini-4-flash", reason: "Quota is low." });',
      );
      yield* Effect.gen(function* () {
        const expected = {
          refusal: expect.stringContaining("Quota is low. Use gemini-4-flash on antigravity"),
        };
        expect(yield* ask({ replaceableIn: null })).toEqual(expected);
        expect(yield* ask({ replaceableIn: "auto" })).toEqual(expected);
      }).pipe(Effect.provide(layerHook(path)));
    }),
  );

  it.live("lets every waiting call pass when the hook never answers", () =>
    Effect.gen(function* () {
      const path = yield* writeHook(
        `export default ({ thread }) => {
          if (thread.title !== "endless") return false;
          const channel = new BroadcastChannel(import.meta.url);
          channel.postMessage("entered");
          channel.close();
          for (;;);
        };`,
      );
      // Concurrent file checks can finish in either order. Wait for the worker to enter the hook.
      const channel = yield* Effect.acquireRelease(
        Effect.sync(() => new NodeWorkerThreads.BroadcastChannel(NodeURL.pathToFileURL(path).href)),
        (channel) => Effect.sync(() => channel.close()),
      );
      const entered = new Promise<void>((resolve) => {
        channel.onmessage = () => resolve();
      });
      yield* Effect.gen(function* () {
        const endless = { thread: { ...question.thread, title: "endless" } };
        const behind = Effect.andThen(
          Effect.promise(() => entered),
          ask(),
        );
        const verdicts = yield* Effect.all([ask(endless), behind], { concurrency: 2 });
        const late = { problem: expect.stringContaining("within 2 seconds") };
        expect(verdicts).toEqual([late, late]);
        // The next call gets a fresh worker.
        expect(yield* ask()).toHaveProperty("refusal");
      }).pipe(Effect.provide(layerHook(path)));
    }).pipe(Effect.scoped),
  );

  it.live("lets the work go ahead on a broken file, and takes a changed one at once", () =>
    Effect.gen(function* () {
      const path = yield* writeHook('throw new Error("bad rules");');
      yield* Effect.gen(function* () {
        const hook = yield* AgentWorkHook;
        const { problem = "" } = yield* ask();
        expect(problem).toContain("bad rules");
        expect([hook.firstReport(problem), hook.firstReport(problem)]).toEqual([true, false]);

        yield* Effect.promise(() => NodeFSP.writeFile(path, "export default 1;"));
        expect(yield* ask()).toEqual({
          problem: expect.stringContaining("exports no default function"),
        });
        expect(hook.firstReport(problem)).toBe(true);

        yield* Effect.promise(() => NodeFSP.writeFile(path, "export default () => false;"));
        expect(yield* ask()).toHaveProperty("refusal");

        yield* Effect.promise(() => NodeFSP.rm(path));
        expect(yield* ask()).toEqual({ problem: expect.stringContaining("no file") });
      }).pipe(Effect.provide(layerHook(path)));
    }),
  );

  it.live("still decides when an unrelated stored secret cannot be read", () =>
    Effect.gen(function* () {
      const path = yield* writeHook(
        'export default ({ thread }) => thread.title === "other" && { model: "gemini-4-flash" };',
      );
      const save = (settingsPath: string) =>
        FileSystem.FileSystem.use((fs) =>
          fs.writeFileString(
            settingsPath,
            JSON.stringify({
              agentWorkHook: path,
              providerInstances,
              mcpServers: {
                docs: {
                  enabled: true,
                  transport: {
                    type: "stdio",
                    command: "docs-server",
                    args: [],
                    env: [{ name: "DOCS_TOKEN", value: "", sensitive: true, valueRedacted: true }],
                  },
                },
              },
            }),
          ),
        );
      yield* Effect.gen(function* () {
        expect(yield* (yield* AgentWorkHook).enabled).toBe(true);
        expect(yield* ask()).toHaveProperty("refusal");
        expect(yield* ask({ thread: { ...question.thread, title: "other" } })).toEqual({
          modelSelection: { instanceId, model: "gemini-4-flash" },
        });
      }).pipe(Effect.provide(layerHook(path, 10, 72, layerLockedSettings(save))));
    }),
  );

  it.live("says so when the settings that name the hook cannot be read", () =>
    Effect.gen(function* () {
      expect(yield* (yield* AgentWorkHook).enabled).toBe(true);
      expect(yield* ask()).toEqual({ problem: expect.stringContaining("could not read") });
    }).pipe(
      Effect.provide(
        layerHook(
          "",
          10,
          72,
          // A folder in the file's place fails every read.
          layerLockedSettings((settingsPath) =>
            FileSystem.FileSystem.use((fs) => fs.makeDirectory(settingsPath)),
          ),
        ),
      ),
    ),
  );

  const example = NodeURL.fileURLToPath(
    new URL("../../../../fork/examples/work-hook.mjs", import.meta.url),
  );
  const plan: AgentWork = { kind: "plan", importance: "normal" };
  const askedFor = (request: string): AgentWork => ({ ...plan, importance: "low", request });
  it.live.each<[string, number, number, AgentWork | undefined, boolean]>([
    ["anything above 50%", 40, 72, undefined, true],
    ["an ordinary review at 40%", 60, 72, { kind: "review", importance: "normal" }, false],
    ["a plan at 40%", 60, 72, plan, true],
    ["a plan at 20%", 80, 72, plan, false],
    ["an important plan at 20%", 80, 72, { ...plan, importance: "high" }, true],
    ["an important plan at 5%", 95, 72, { ...plan, importance: "high" }, false],
    ["what a person asked for at 5%", 95, 72, askedFor(personQuote), true],
    ["a reordered request at 5%", 95, 72, askedFor("deploy production not staging"), false],
    ["a reformatted request at 5%", 95, 72, askedFor("Deploy “staging”\nnot production"), true],
    ["an invented request at 5%", 95, 72, askedFor("no such message was ever sent"), false],
    ["a quote that could be from anywhere at 5%", 95, 72, askedFor("tests"), false],
    ["a request T3 wrote itself at 5%", 95, 72, askedFor(serverQuote), false],
    ["anything in the last hour", 95, 0.5, undefined, true],
  ])("the example decides about %s", ([, used, hours, agentWork, allowed]) =>
    Effect.gen(function* () {
      const messages = [agentWork === undefined ? {} : { agentWork }];
      const verdicts = [
        yield* ask({ messages }),
        yield* ask({
          messages,
          thread: { ...question.thread, id: threadId, isNew: false },
          replaceableIn: null,
        }),
      ];
      for (const verdict of verdicts) {
        expect(verdict).toEqual(
          allowed ? {} : { refusal: expect.stringContaining(`${100 - used}% of its weekly`) },
        );
      }
    }).pipe(Effect.provide(layerHook(example, used, hours))),
  );
});
