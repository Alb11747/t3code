import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import type {
  OrchestrationV2ServerCommand,
  OrchestrationV2IssueWatch,
} from "@t3tools/contracts/orchestrationV2";
import { CommandId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import { ServerConfig } from "../config.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { v2PullRequestThread } from "../../testkit/PullRequestFixtures.ts";
import {
  createWatchingThread,
  layerTest,
  send,
} from "../orchestration-v2/ThreadStop.fork.testkit.ts";
import { ServerActivation } from "../serverActivation.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as IssueWatchService from "./IssueWatchService.fork.ts";

const THREAD_ID = ThreadId.make("thread-1");
const ISSUE = {
  host: "github.com",
  repository: "acme/app",
  number: 7,
  url: "https://github.com/acme/app/issues/7",
};

interface FakeGitHub {
  issue: {
    state: string;
    state_reason?: string | null;
    updated_at: string;
    pull_request?: object;
  };
  comments: Array<{ id: number; updated_at: string; login: string; body: string }>;
  settledAt: string | null;
  settledOverride: "settled" | null;
  issueWatches: ReadonlyArray<OrchestrationV2IssueWatch>;
  viewer: string;
  dispatchFailures: number;
  duringRead?: Effect.Effect<void>;
}

const setup = () => {
  const github: FakeGitHub = {
    issue: { state: "open", updated_at: "2026-10-01T00:00:00Z" },
    comments: [{ id: 1, updated_at: "2026-09-30T00:00:00Z", login: "alice", body: "old" }],
    settledAt: null,
    settledOverride: null,
    issueWatches: [],
    viewer: "agent",
    dispatchFailures: 0,
  };
  const dispatched: Array<OrchestrationV2ServerCommand> = [];
  const apiCalls: Array<string> = [];
  const respond = (apiPath: string) => {
    apiCalls.push(apiPath);
    if (apiPath === "user") return { login: github.viewer };
    const [route, query = ""] = apiPath.split("?");
    if (route?.startsWith("repos/acme/app/issues/") && !route.endsWith("/comments"))
      return github.issue;
    const params = new URLSearchParams(query);
    const since = Date.parse(params.get("since")!);
    const perPage = Number(params.get("per_page"));
    const page = Number(params.get("page"));
    return github.comments
      .filter((comment) => Date.parse(comment.updated_at) >= since)
      .toSorted((left, right) => left.id - right.id)
      .slice((page - 1) * perPage, page * perPage)
      .map((comment) => ({
        id: comment.id,
        html_url: `${ISSUE.url}#issuecomment-${comment.id}`,
        updated_at: comment.updated_at,
        body: comment.body,
        user: { login: comment.login },
      }));
  };
  const layer = Layer.mergeAll(
    Layer.mock(VcsProcess.VcsProcess)({
      run: (input) =>
        Effect.as(github.duringRead ?? Effect.void, {
          exitCode: 0 as VcsProcess.VcsProcessOutput["exitCode"],
          stdout: JSON.stringify(respond(input.args.at(-1)!)),
          stderr: "",
          stdoutTruncated: false,
          stderrTruncated: false,
        }),
    }),
    Layer.mock(Orchestrator.OrchestratorV2)({
      dispatch: (command) =>
        github.dispatchFailures-- > 0
          ? Effect.die(new Error("orchestrator unavailable"))
          : Effect.sync(() => {
              if (command.type === "thread.issue-watch.sync") {
                const matches = (watch: OrchestrationV2IssueWatch) =>
                  watch.host === command.host &&
                  watch.repository === command.repository &&
                  watch.number === command.number;
                const current = github.issueWatches.find(matches);
                if (command.startedAt !== undefined && current?.startedAt !== command.startedAt)
                  return { sequence: dispatched.length, storedEvents: [] };
                if (github.settledOverride === "settled" && command.watch !== null)
                  return { sequence: dispatched.length, storedEvents: [] };
                github.issueWatches = [
                  ...github.issueWatches.filter((watch) => !matches(watch)),
                  ...(command.watch === null ? [] : [command.watch]),
                ];
              }
              dispatched.push(command);
              return { sequence: dispatched.length, storedEvents: [] };
            }),
    }),
    Layer.mock(ProjectionStore.ProjectionStoreV2)({
      getThreadShell: (threadId) =>
        Effect.succeed({
          ...v2PullRequestThread({
            id: threadId,
            projectId: ProjectId.make("project-1"),
            title: "Thread",
            modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            pullRequests: [],
            latestUserMessageAt: null,
            createdAt: "2026-10-01T00:00:00.000Z",
            updatedAt: "2026-10-01T00:00:00.000Z",
            archivedAt: null,
            settledOverride: github.settledOverride,
            settledAt: github.settledAt,
          }),
          issueWatches: github.issueWatches,
        }),
      getThreadsWithIssueWatches: () =>
        Effect.succeed(
          github.issueWatches.length === 0
            ? []
            : [{ id: THREAD_ID, issueWatches: github.issueWatches }],
        ),
    }),
    ServerConfig.layerTest(process.cwd(), { prefix: "t3-issue-watch-" }),
  ).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));
  // Holds the background sweep so each test runs sweeps itself.
  const service = IssueWatchService.make.pipe(
    Effect.provideService(ServerActivation, Effect.never),
  );
  const wakes = () =>
    dispatched.flatMap((command) =>
      command.type === "thread.issue-watch.sync" && command.wake ? [command.wake.text] : [],
    );
  return { github, dispatched, apiCalls, wakes, layer, service };
};

describe("IssueWatchService", () => {
  it.effect("bounds concurrent watches before GitHub reads and reuses released slots", () => {
    const { github, apiCalls, layer, service } = setup();
    const issue = (number: number) => ({
      ...ISSUE,
      number,
      url: `https://github.com/acme/app/issues/${number}`,
    });
    return Effect.gen(function* () {
      const watches = yield* service;
      const results = yield* Effect.all(
        Array.from({ length: 11 }, (_, index) =>
          Effect.result(watches.watch(THREAD_ID, issue(index + 1))),
        ),
        { concurrency: "unbounded" },
      );
      expect(github.issueWatches).toHaveLength(10);
      expect(results.filter((result) => result._tag === "Success")).toHaveLength(10);
      const rejected = results.findIndex((result) => result._tag === "Failure") + 1;
      expect(apiCalls).toHaveLength(20);
      const existing = github.issueWatches[0]!;
      expect((yield* watches.watch(THREAD_ID, existing)).wasWatching).toBe(true);
      const error = yield* Effect.flip(watches.watch(THREAD_ID, issue(rejected)));
      expect(error.detail).toContain("10");
      expect(apiCalls).toHaveLength(20);
      yield* watches.unwatch(THREAD_ID, existing);
      expect((yield* watches.watch(THREAD_ID, issue(rejected))).wasWatching).toBe(false);
      expect(github.issueWatches).toHaveLength(10);
      expect(apiCalls).toHaveLength(22);
    }).pipe(Effect.scoped, Effect.provide(layer));
  });

  it.effect("Stop cancels an issue watch still reading GitHub", () => {
    const { github, layer, service } = setup();
    return Effect.gen(function* () {
      const engine = yield* Orchestrator.OrchestratorV2;
      yield* createWatchingThread(THREAD_ID, 1);
      yield* send(THREAD_ID, "work", "start_immediately");
      const watches = yield* service;
      github.duringRead = engine
        .dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop-watch"),
          threadId: THREAD_ID,
        })
        .pipe(Effect.asVoid, Effect.orDie);
      const result = yield* Effect.result(watches.watch(THREAD_ID, ISSUE));
      delete github.duringRead;
      expect(result._tag).toBe("Failure");
      github.issue.updated_at = "2026-10-01T00:10:00Z";
      github.comments.push({
        id: 2,
        updated_at: github.issue.updated_at,
        login: "bob",
        body: "Hi",
      });
      yield* watches.sweep;
      const projection = yield* engine.getThreadProjection(THREAD_ID);
      expect(projection.thread.issueWatches ?? []).toHaveLength(0);
      expect(projection.runs).toHaveLength(1);
      expect((yield* watches.watch(THREAD_ID, ISSUE)).wasWatching).toBe(false);
    }).pipe(Effect.scoped, Effect.provide(Layer.merge(layer, layerTest)));
  });

  it.effect("wakes on comments from others after the watch starts, once each", () => {
    const { github, wakes, dispatched, layer, service } = setup();
    return Effect.gen(function* () {
      const watches = yield* service;
      expect(yield* watches.watch(THREAD_ID, ISSUE)).toMatchObject({
        watching: true,
        wasWatching: false,
      });
      expect((yield* watches.watch(THREAD_ID, ISSUE)).wasWatching).toBe(true);

      yield* watches.sweep;
      expect(wakes()).toEqual([]);
      expect(dispatched).toHaveLength(1);

      github.viewer = "second-account";
      github.issue = { state: "open", updated_at: "2026-10-01T00:10:00Z" };
      github.comments.push(
        { id: 2, updated_at: "2026-10-01T00:05:00Z", login: "second-account", body: "my reply" },
        { id: 3, updated_at: "2026-10-01T00:10:00Z", login: "bob", body: "Still broken on 1.2" },
      );
      yield* watches.sweep;
      yield* watches.sweep;
      expect(wakes()).toHaveLength(1);
      expect(wakes()[0]).toContain('bob: "Still broken on 1.2"');
      expect(wakes()[0]).not.toContain("my reply");
    }).pipe(Effect.scoped, Effect.provide(layer));
  });

  it.effect("stops after unwatch, and keeps watches across restarts", () => {
    const { github, wakes, layer, service } = setup();
    return Effect.gen(function* () {
      const config = yield* ServerConfig;
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const legacyPath = path.join(config.stateDir, "issue-watches.json");
      yield* fs.makeDirectory(config.stateDir, { recursive: true });
      yield* fs.writeFileString(
        legacyPath,
        JSON.stringify({
          version: 1,
          watches: [
            {
              threadId: THREAD_ID,
              ...ISSUE,
              startedAt: "2026-10-01T00:00:00.000Z",
              commentsThrough: "2026-10-01T00:00:00Z",
              commentIds: [1],
              wakes: 0,
            },
          ],
        }),
      );
      yield* Effect.scoped(
        Effect.gen(function* () {
          const watches = yield* service;
          expect((yield* watches.watch(THREAD_ID, ISSUE)).wasWatching).toBe(true);
        }),
      );
      expect(JSON.parse(yield* fs.readFileString(legacyPath)) as unknown).toEqual({
        version: 1,
        watches: [],
      });
      const restarted = yield* service;
      github.issue = { state: "open", updated_at: "2026-10-01T00:10:00Z" };
      github.comments.push({ id: 2, updated_at: "2026-10-01T00:10:00Z", login: "bob", body: "hi" });
      yield* restarted.sweep;
      expect(wakes()).toHaveLength(1);
      expect((yield* restarted.unwatch(THREAD_ID, ISSUE)).wasWatching).toBe(true);
      github.issue = { state: "open", updated_at: "2026-10-01T00:20:00Z" };
      github.comments.push({ id: 3, updated_at: "2026-10-01T00:20:00Z", login: "bob", body: "?" });
      yield* restarted.sweep;
      expect(wakes()).toHaveLength(1);
      const afterUnwatch = yield* service;
      expect((yield* afterUnwatch.unwatch(THREAD_ID, ISSUE)).wasWatching).toBe(false);
    }).pipe(Effect.scoped, Effect.provide(layer));
  });

  it.effect("ends the watch with one wake when the issue closes", () => {
    const { github, wakes, layer, service } = setup();
    return Effect.gen(function* () {
      const watches = yield* service;
      yield* watches.watch(THREAD_ID, ISSUE);
      github.issue = {
        state: "closed",
        state_reason: "completed",
        updated_at: "2026-10-02T00:00:00Z",
      };
      yield* watches.sweep;
      yield* watches.sweep;
      expect(wakes()).toHaveLength(1);
      expect(wakes()[0]).toContain("The issue was closed as completed.");
      expect((yield* watches.unwatch(THREAD_ID, ISSUE)).wasWatching).toBe(false);
    }).pipe(Effect.scoped, Effect.provide(layer));
  });

  it.effect("keeps watching through normal turn completion and the next sweep", () => {
    const { github, wakes, layer, service } = setup();
    return Effect.gen(function* () {
      const watches = yield* service;
      yield* watches.watch(THREAD_ID, ISSUE);
      github.settledAt = "2026-10-01T00:05:00.000Z";
      yield* watches.sweep;
      github.issue = { state: "open", updated_at: "2026-10-01T00:10:00Z" };
      github.comments.push({ id: 2, updated_at: "2026-10-01T00:10:00Z", login: "bob", body: "hi" });
      yield* watches.sweep;
      expect(wakes()).toHaveLength(1);
      expect((yield* watches.unwatch(THREAD_ID, ISSUE)).wasWatching).toBe(true);
    }).pipe(Effect.scoped, Effect.provide(layer));
  });

  it.effect("ends the watch silently when its thread is explicitly settled", () => {
    const { github, wakes, layer, service } = setup();
    return Effect.gen(function* () {
      const watches = yield* service;
      yield* watches.watch(THREAD_ID, ISSUE);
      github.settledAt = "2026-10-02T00:00:00.000Z";
      github.settledOverride = "settled";
      github.issue = { state: "open", updated_at: "2026-10-02T00:00:00Z" };
      github.comments.push({ id: 2, updated_at: "2026-10-02T00:00:00Z", login: "bob", body: "hi" });
      yield* watches.sweep;
      expect(wakes()).toEqual([]);
      expect((yield* watches.unwatch(THREAD_ID, ISSUE)).wasWatching).toBe(false);
    }).pipe(Effect.scoped, Effect.provide(layer));
  });

  it.effect("reads every page and same-second comments before moving the cursor", () => {
    const { github, wakes, layer, service } = setup();
    return Effect.gen(function* () {
      const watches = yield* service;
      yield* watches.watch(THREAD_ID, ISSUE);
      // Same second as the issue's timestamp when the watch started, which stays unchanged.
      github.comments.push({ id: 2, updated_at: "2026-10-01T00:00:00Z", login: "bob", body: "a" });
      yield* watches.sweep;
      expect(wakes()).toHaveLength(1);

      github.issue = { state: "open", updated_at: "2026-10-01T01:00:00Z" };
      for (let id = 3; id <= 122; id++) {
        github.comments.push({ id, updated_at: "2026-10-01T00:30:00Z", login: "bob", body: "b" });
      }
      // GitHub orders by ID, so an old comment edited later lands on the first page.
      github.comments[0] = { ...github.comments[0]!, updated_at: "2026-10-01T00:59:00Z" };
      yield* watches.sweep;
      yield* watches.sweep;
      expect(wakes()).toHaveLength(2);
      expect(wakes()[1]).toContain("121 new comments");
    }).pipe(Effect.scoped, Effect.provide(layer));
  });

  it.effect("keeps an update until its wake is delivered", () => {
    const { github, wakes, layer, service } = setup();
    return Effect.gen(function* () {
      const watches = yield* service;
      yield* watches.watch(THREAD_ID, ISSUE);
      github.issue = { state: "closed", state_reason: null, updated_at: "2026-10-02T00:00:00Z" };
      github.dispatchFailures = 1;
      yield* watches.sweep;
      expect(wakes()).toEqual([]);
      yield* watches.sweep;
      expect(wakes()).toHaveLength(1);
      expect(wakes()[0]).toContain("The issue was closed.");
    }).pipe(Effect.scoped, Effect.provide(layer));
  });

  it.effect("refuses closed issues and pull requests", () => {
    const { github, layer, service } = setup();
    return Effect.gen(function* () {
      const watches = yield* service;
      github.issue = { ...github.issue, pull_request: {} };
      const pullRequest = yield* Effect.flip(watches.watch(THREAD_ID, ISSUE));
      expect(pullRequest.detail).toContain("watch_pull_request");
      github.issue = { state: "closed", updated_at: "2026-10-01T00:00:00Z" };
      const closed = yield* Effect.flip(watches.watch(THREAD_ID, ISSUE));
      expect(closed.detail).toBe("Issue #7 is closed.");
    }).pipe(Effect.scoped, Effect.provide(layer));
  });
});
