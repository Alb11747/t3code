import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ServerConfig from "../config.ts";
import * as GitVcsDriver from "./GitVcsDriver.ts";
import { makeGitVcsDriverCore, upstreamRemoteFromConfig } from "./GitVcsDriverCore.ts";

const layerTest = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-git-status-poll-test-",
}).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const makeDriver = Effect.gen(function* () {
  const delegate = yield* ChildProcessSpawner.ChildProcessSpawner;
  const spawned: Array<ReadonlyArray<string>> = [];
  const spawner = ChildProcessSpawner.make((command) =>
    Effect.gen(function* () {
      if (ChildProcess.isStandardCommand(command)) spawned.push(command.args.map(String));
      return yield* delegate.spawn(command);
    }),
  );
  const driver = yield* makeGitVcsDriverCore().pipe(
    Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
  );
  const git = (cwd: string, ...args: ReadonlyArray<string>) =>
    driver
      .execute({
        operation: "GitVcsDriver.test.git",
        cwd,
        args: ["-c", "user.name=Test", "-c", "user.email=test@example.invalid", ...args],
        timeoutMs: 10_000,
      })
      .pipe(Effect.map((result) => result.stdout.trim()));
  return { driver, git, spawned };
});

// A checkout of `main` tracking `origin/main` in a bare repository beside it.
const makeTracked = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { driver, git, spawned } = yield* makeDriver;
  const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "t3-status-poll-" }));
  const remote = path.join(root, "remote.git");
  const cwd = path.join(root, "work");
  yield* fs.makeDirectory(cwd);
  yield* git(cwd, "init", "--quiet", "--initial-branch=main");
  yield* git(cwd, "commit", "--quiet", "--allow-empty", "-m", "first");
  yield* git(root, "clone", "--quiet", "--bare", cwd, remote);
  yield* git(cwd, "remote", "add", "origin", remote);
  yield* git(cwd, "fetch", "--quiet", "origin");
  yield* git(cwd, "branch", "--quiet", "--set-upstream-to=origin/main", "main");
  yield* git(cwd, "remote", "set-head", "origin", "main");
  return { driver, git, spawned, root, remote, cwd };
});

describe("upstreamRemoteFromConfig", () => {
  // Every layout it answers must match Git; the rest fall back to asking Git.
  it.effect.each([
    ["tracking origin", []],
    [
      "no upstream",
      [
        ["--unset-all", "branch.main.remote"],
        ["--unset-all", "branch.main.merge"],
      ],
    ],
    ["remote without merge", [["--unset-all", "branch.main.merge"]]],
    ["merge without remote", [["--unset-all", "branch.main.remote"]]],
    ["empty merge", [["branch.main.merge", ""]]],
    ["local upstream", [["branch.main.remote", "."]]],
    ["unknown remote", [["branch.main.remote", "ghost"]]],
    ["URL remote", [["branch.main.remote", "https://example.invalid/r.git"]]],
    ["custom refspec", [["remote.origin.fetch", "+refs/heads/main:refs/remotes/mirror/main"]]],
    ["repeated remote", [["--add", "branch.main.remote", "origin"]]],
  ] satisfies ReadonlyArray<[string, ReadonlyArray<ReadonlyArray<string>>]>)(
    "%s",
    ([name, edits]) =>
      Effect.gen(function* () {
        const { git, cwd } = yield* makeTracked;
        for (const edit of edits) yield* git(cwd, "config", ...edit);
        const config = yield* git(cwd, "config", "--list", "-z");
        const derived = upstreamRemoteFromConfig(
          { stdout: config, stdoutTruncated: false },
          "main",
        );
        const actual = yield* git(
          cwd,
          "for-each-ref",
          "--format=%(upstream:remotename)",
          "refs/heads/main",
        );
        if (derived !== undefined) assert.equal(derived, actual);
        if (name === "tracking origin") assert.equal(derived, "origin");
      }).pipe(Effect.scoped, Effect.provide(layerTest)),
  );
});

it.effect(
  "a status poll fetches the upstream without asking Git for its remote or alternates",
  () =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const { driver, git, spawned, root, remote, cwd } = yield* makeTracked;
      const other = path.join(root, "other");
      yield* git(root, "clone", "--quiet", remote, other);
      yield* git(other, "commit", "--quiet", "--allow-empty", "-m", "second");
      yield* git(other, "push", "--quiet", "origin", "main");
      spawned.length = 0;

      const poll = yield* driver
        .readStatusPoll(cwd, "main", true)
        .pipe(Effect.provideService(GitVcsDriver.AwaitStatusFetch, true));

      // Git 2.28+ fetches once through a reference-transaction hook; older Git dry-runs first.
      const fetchIndex = spawned.findIndex(
        (args) => args.includes("fetch") && args.includes("--no-write-fetch-head"),
      );
      assert.isAtLeast(fetchIndex, 0);
      assert.isFalse(
        spawned.some((args) => args.some((arg) => arg.includes("upstream:remotename"))),
      );
      // The hourly repack after a fetch still counts objects; the fetch itself does not need to.
      assert.isFalse(spawned.slice(0, fetchIndex).some((args) => args.includes("count-objects")));
      const reads = spawned.filter((args) => args.includes("config") && args.includes("--list"));
      assert.deepEqual(reads, [["config", "--includes", "--list", "-z"]]);
      assert.equal(poll?.details.upstreamRef, "origin/main");
      assert.equal(poll?.details.behindCount, 1);
      assert.equal(poll?.details.aheadCount, 0);
      assert.isTrue(poll?.details.isDefaultBranch);
    }).pipe(Effect.scoped, Effect.provide(layerTest)),
);
