#!/usr/bin/env node
// Fails when a committed GT catalog drifts from the source: `gt generate --check` would write a
// different en.json, or a locale catalog's keys differ from en.json. Needs no GT credentials or network.
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Argument from "effect/cli/Argument";
import * as Command from "effect/cli/Command";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { englishOnlyFixHint, englishOnlyGtConfig } from "./i18n-english-only.fork.ts";

const GtConfig = Schema.fromJsonString(
  Schema.Struct({
    defaultLocale: Schema.String,
    locales: Schema.Array(Schema.String),
    files: Schema.Struct({ gt: Schema.Struct({ output: Schema.String }) }),
  }),
);
const decodeGtConfig = Schema.decodeEffect(GtConfig);

const APPS = ["apps/web", "apps/mobile", "apps/desktop"] as const;

export const checkCatalogs = Effect.fn("i18nCheck")(function* (apps: ReadonlyArray<string>) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const root = yield* path.fromFileUrl(new URL("..", import.meta.url));
  let failed = false;
  let drifted = false;

  const check = Effect.fnUntraced(function* (app: string) {
    const cwd = path.join(root, app);
    if (!(yield* fs.exists(path.join(cwd, "node_modules/gt/bin/main.js")))) {
      failed = true;
      yield* Console.error(
        `${app}: GT CLI is missing. Install this app's dependencies before checking catalogs.`,
      );
      return;
    }
    // The gt CLI runs through Node because the `.bin/gt` shim is a shell script Windows cannot spawn.
    const gt = yield* Effect.scoped(
      Effect.gen(function* () {
        const handle = yield* spawner.spawn(
          ChildProcess.make(
            "node",
            [
              "node_modules/gt/bin/main.js",
              "generate",
              "--check",
              "--config",
              englishOnlyGtConfig(cwd),
            ],
            { cwd },
          ),
        );
        const [output, exitCode] = yield* Effect.all(
          [Stream.mkString(Stream.decodeText(handle.all)), handle.exitCode],
          { concurrency: 2 },
        );
        return { output, exitCode };
      }),
    ).pipe(Effect.result);
    if (gt._tag === "Failure") {
      failed = true;
      yield* Console.error(`${app}: GT check did not complete: ${gt.failure.message}`);
      return;
    }
    if (gt.success.exitCode !== 0) {
      failed = true;
      drifted = true;
      yield* Console.error(`${app}: catalog check failed\n${gt.success.output}`);
    }

    // The generator parses JSON, which keeps the last value of a duplicate key after a merge.
    const config = yield* decodeGtConfig(
      yield* fs.readFileString(path.join(cwd, "gt.config.json")),
    );
    for (const locale of [config.defaultLocale, ...config.locales]) {
      const file = path.join(cwd, config.files.gt.output.replace("[locale]", locale));
      const seen = new Set<string>();
      for (const [, key = ""] of (yield* fs.readFileString(file)).matchAll(/^ {2}"([^"]+)":/gm)) {
        if (seen.has(key)) {
          failed = true;
          yield* Console.error(`${app}: ${locale}.json has ${key} more than once; keep one entry`);
        }
        seen.add(key);
      }
    }
  });
  yield* Effect.forEach(new Set(apps), check, { concurrency: "unbounded", discard: true });

  if (failed) {
    if (drifted) {
      yield* Console.error(englishOnlyFixHint);
    }
    yield* Effect.sync(() => (process.exitCode = 1));
  } else {
    yield* Console.log(`i18n catalogs match the source in ${apps.join(", ")}.`);
  }
});

const command = Command.make(
  "i18n-check",
  {
    apps: Argument.Literals("app", APPS).pipe(
      Argument.withDescription("Apps to check. Defaults to all of them."),
      Argument.variadic(),
    ),
  },
  ({ apps }) => checkCatalogs(apps.length > 0 ? apps : APPS),
).pipe(Command.withDescription("Check that committed GT catalogs match the source."));

if (import.meta.main) {
  Command.run(command, { version: "0.0.0" }).pipe(
    Effect.provide(NodeServices.layer),
    NodeRuntime.runMain,
  );
}
