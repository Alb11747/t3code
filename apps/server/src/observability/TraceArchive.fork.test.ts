// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it as effectIt } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { afterEach, expect } from "vite-plus/test";

import { archiveName, archiveOnce } from "./TraceArchive.fork.ts";

const tempDirectories: string[] = [];
afterEach(() => {
  for (const directory of tempDirectories.splice(0)) {
    NodeFS.rmSync(directory, { recursive: true, force: true });
  }
});

const segment = (path: string, text: string, minute: number) => {
  NodeFS.writeFileSync(path, text);
  const mtime = new Date(Date.UTC(2026, 11, 11, 12, minute));
  NodeFS.utimesSync(path, mtime, mtime);
  return mtime;
};

effectIt.layer(NodeServices.layer)("server trace archive", (it) => {
  it.effect("keeps segments the plain rotation drops, once each, within its budget", () =>
    Effect.gen(function* () {
      const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3code-trace-archive-"));
      tempDirectories.push(directory);
      const traceFilePath = NodePath.join(directory, "server.trace.ndjson");
      const archiveDir = NodePath.join(directory, "archive");
      const options = { traceFilePath, archiveDir, maxArchiveBytes: 1024 * 1024 };
      const archived = () =>
        Object.fromEntries(
          NodeFS.readdirSync(archiveDir)
            .toSorted()
            .map((name) => [
              name,
              NodeZlib.gunzipSync(NodeFS.readFileSync(NodePath.join(archiveDir, name))).toString(),
            ]),
        );

      const oldest = segment(`${traceFilePath}.2`, "a\n", 1);
      const older = segment(`${traceFilePath}.1`, "b\n", 2);
      NodeFS.writeFileSync(traceFilePath, "active\n");
      yield* archiveOnce(options);
      expect(archived()).toEqual({ [archiveName(oldest)]: "a\n", [archiveName(older)]: "b\n" });

      // A rotation with maxFiles 2: .2 is dropped, .1 moves to .2 keeping its mtime.
      NodeFS.renameSync(`${traceFilePath}.1`, `${traceFilePath}.2`);
      const newest = segment(`${traceFilePath}.1`, "c\n", 3);
      yield* archiveOnce(options);
      expect(archived()).toEqual({
        [archiveName(oldest)]: "a\n",
        [archiveName(older)]: "b\n",
        [archiveName(newest)]: "c\n",
      });

      const sizes = NodeFS.readdirSync(archiveDir).map(
        (name) => NodeFS.statSync(NodePath.join(archiveDir, name)).size,
      );
      yield* archiveOnce({ ...options, maxArchiveBytes: sizes[0]! + sizes[1]! });
      expect(Object.keys(archived())).toEqual([archiveName(older), archiveName(newest)]);
    }),
  );
});
