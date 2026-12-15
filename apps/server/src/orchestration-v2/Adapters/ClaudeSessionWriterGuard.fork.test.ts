// oxlint-disable effecttsgo/node-builtin-import -- The probe test needs a real child process.
import * as NodeChildProcess from "node:child_process";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as TestClock from "effect/testing/TestClock";

import {
  ClaudeSessionInUseError,
  makeClaudeProcessProbe,
  ownClaudePids,
  refuseOtherClaudeWriter,
  trackOwnClaudeProcess,
  type ClaudeProcessProbe,
  type ClaudeRegistryEntry,
  type ClaudeWriterKind,
} from "./ClaudeSessionWriterGuard.fork.ts";

const SESSION = "bb2fbd78-0000-4000-8000-000000000000";
const linuxHost = HostProcess.Platform.defaultValue() === "linux";
const isSessionInUse = Schema.is(ClaudeSessionInUseError);

const registry = Effect.fn("registry")(function* (
  entries: ReadonlyArray<Partial<ClaudeRegistryEntry> | string>,
) {
  const fs = yield* FileSystem.FileSystem;
  const home = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-writer-guard-" });
  yield* fs.makeDirectory(`${home}/sessions`);
  yield* Effect.forEach(entries, (entry, index) =>
    fs.writeFileString(
      `${home}/sessions/${typeof entry === "string" ? index : entry.pid}.json`,
      typeof entry === "string" ? entry : JSON.stringify({ sessionId: SESSION, ...entry }),
    ),
  );
  return home;
});

/** Each pid answers its kinds in order, repeating the last one; `classified` marks the first call. */
const scriptedProbe = Effect.fn("scriptedProbe")(function* (
  kinds: Record<number, ReadonlyArray<ClaudeWriterKind>>,
) {
  const classified = yield* Deferred.make<void>();
  const calls = new Map<number, number>();
  const probe = {
    classify: (entry) =>
      Deferred.succeed(classified, undefined).pipe(
        Effect.andThen(
          Effect.sync(() => {
            const seen = calls.get(entry.pid) ?? 0;
            calls.set(entry.pid, seen + 1);
            const answers = kinds[entry.pid] ?? ["gone"];
            return answers[Math.min(seen, answers.length - 1)] ?? "gone";
          }),
        ),
      ),
  } satisfies ClaudeProcessProbe;
  return { probe, classified: Deferred.await(classified) };
});

/** Runs the check past its grace window once it has classified the registry. */
const checkPastGrace = Effect.fn("checkPastGrace")(function* (
  claudeHome: string,
  kinds: Record<number, ReadonlyArray<ClaudeWriterKind>>,
) {
  const { probe, classified } = yield* scriptedProbe(kinds);
  const fiber = yield* check(claudeHome, probe).pipe(Effect.exit, Effect.forkChild);
  yield* classified;
  yield* TestClock.adjust("16 seconds");
  return yield* Fiber.join(fiber);
});

const check = (claudeHome: string, probe: ClaudeProcessProbe) =>
  refuseOtherClaudeWriter({ claudeHome, sessionId: SESSION, probe, threadId: "thread-guard" });

it.layer(NodeServices.layer)("ClaudeSessionWriterGuard", (it) => {
  // Dec 9, 2026: a dev server on a copied live database resumed session bb2fbd78 while the live
  // server's claude still had it open, and the two processes forked its transcript.
  it.effect("refuses to resume a session another live server's claude has open", () =>
    Effect.gen(function* () {
      const home = yield* registry([{ pid: 41 }]);
      const exit = yield* checkPastGrace(home, { 41: ["foreign"] });
      assert.isTrue(Exit.isFailure(exit) && isSessionInUse(Cause.squash(exit.cause)));
    }),
  );

  it.effect("resumes once the other writer exits within the grace window", () =>
    Effect.gen(function* () {
      const home = yield* registry([{ pid: 41 }]);
      const exit = yield* checkPastGrace(home, { 41: ["foreign", "gone"] });
      assert.isTrue(Exit.isSuccess(exit));
    }),
  );

  // A crash leaves the old CLI's registry file behind; the restarted server must still resume.
  it.effect("ignores dead, own and other-session entries and an unreadable registry", () =>
    Effect.gen(function* () {
      const home = yield* registry([
        { pid: 41 },
        { pid: 42 },
        { pid: 43, sessionId: "another-session" },
        "{not json",
      ]);
      const { probe } = yield* scriptedProbe({ 41: ["gone"], 42: ["own"], 43: ["foreign"] });
      assert.isTrue(Exit.isSuccess(yield* Effect.exit(check(home, probe))));
      const fs = yield* FileSystem.FileSystem;
      const empty = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-writer-guard-" });
      assert.isTrue(Exit.isSuccess(yield* Effect.exit(check(empty, probe))));
      yield* fs.writeFileString(`${empty}/sessions`, "not a directory");
      assert.isTrue(Exit.isSuccess(yield* Effect.exit(check(empty, probe))));
    }),
  );

  // The live install is Windows: a reused pid there must not strand a thread, so it only logs.
  it.effect("only warns about a live pid it cannot identify on Windows or macOS", () =>
    Effect.gen(function* () {
      const home = yield* registry([{ pid: process.pid, procStart: "1", pidDomain: "x" }]);
      for (const platform of ["win32", "darwin"] as const) {
        const probe = yield* makeClaudeProcessProbe(platform, new Set());
        assert.equal(yield* probe.classify({ pid: process.pid, sessionId: SESSION }), "unproven");
        assert.isTrue(Exit.isSuccess(yield* Effect.exit(check(home, probe))));
      }
    }),
  );

  it.effect.skipIf(!linuxHost)("proves identity on Linux from /proc", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const { PATH } = yield* HostProcess.Environment;
      const spawn = Effect.acquireRelease(
        Effect.sync(() =>
          NodeChildProcess.spawn("sleep", ["30"], { env: { PATH }, stdio: "ignore" }),
        ),
        (child) => Effect.sync(() => child.kill("SIGKILL")),
      );
      const entryFor = Effect.fn("entryFor")(function* (pid: number | undefined) {
        assert.isDefined(pid);
        const stat = yield* fs.readFileString(`/proc/${pid}/stat`);
        return {
          pid: pid ?? 0,
          sessionId: SESSION,
          procStart: stat.slice(stat.lastIndexOf(")") + 2).split(" ")[19] ?? "",
          pidDomain: `linux::${yield* fs.readLink("/proc/self/ns/pid")}`,
        };
      });
      const ownChild = yield* spawn;
      trackOwnClaudeProcess(ownChild);
      const own = yield* entryFor(ownChild.pid);
      const other = yield* entryFor((yield* spawn).pid);
      const probe = yield* makeClaudeProcessProbe("linux", ownClaudePids);
      assert.equal(yield* probe.classify(own), "own");
      assert.equal(yield* probe.classify(other), "foreign");
      assert.equal(yield* probe.classify({ ...other, procStart: "1" }), "gone");
      assert.equal(yield* probe.classify({ ...other, pidDomain: "linux::pid:[1]" }), "unproven");
    }),
  );
});
