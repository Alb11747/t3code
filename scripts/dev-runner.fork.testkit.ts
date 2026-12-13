import * as Scope from "effect/Scope";
import * as FileSystem from "effect/FileSystem";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";

export function runDevRunnerForkSuite({
  makeWorktree,
  spawnedHome,
}: {
  makeWorktree: Effect.Effect<string, never, Scope.Scope>;
  spawnedHome: (input: {
    t3Home: string | undefined;
    cwd: string;
    ambientHome: string | undefined;
    userHome?: string;
    allowLiveHome?: boolean;
  }) => Effect.Effect<
    string | undefined,
    { _tag: string; message: string },
    NodeServices.NodeServices | Scope.Scope
  >;
}) {
  it.effect("refuses the live ~/.t3 unless a worktree, --home-dir or opt-out avoids it", () =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const root = yield* makeWorktree;
      const userHome = yield* makeWorktree;
      const liveHome = path.join(userHome, ".t3");
      const fs = yield* FileSystem.FileSystem;
      yield* fs.makeDirectory(liveHome);
      yield* fs.symlink(liveHome, path.join(userHome, "link"));
      const live = { t3Home: undefined, cwd: path.dirname(root), userHome, ambientHome: liveHome };

      for (const t3Home of [undefined, liveHome, path.join(userHome, "link")]) {
        const selected = t3Home === undefined ? {} : { t3Home, ambientHome: undefined };
        const error = yield* Effect.flip(spawnedHome({ ...live, ...selected }));
        assert.equal(error._tag, "DevRunnerLiveHomeError");
        assert.include(error.message, t3Home ?? liveHome);
      }
      // No home: the server keeps dev state in ~/.t3/dev.
      assert.equal(yield* spawnedHome({ ...live, ambientHome: undefined }), undefined);
      assert.equal(
        yield* spawnedHome({ ...live, cwd: root }),
        path.join(path.resolve(root), ".t3"),
      );
      assert.equal(
        yield* spawnedHome({ ...live, t3Home: "/tmp/explicit-home" }),
        path.resolve("/tmp/explicit-home"),
      );
      assert.equal(yield* spawnedHome({ ...live, allowLiveHome: true }), liveHome);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
}
