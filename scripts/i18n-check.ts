#!/usr/bin/env node
// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-console -- A one-shot CI check; synchronous Node APIs keep it small.
// Fails when a committed GT catalog drifts from the source: `gt generate --check` would write a
// different en.json, or a locale catalog's keys differ from en.json. Needs no GT credentials or network.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { englishOnlyFixHint, englishOnlyGtConfig } from "./i18n-english-only.fork.ts";

const APPS = ["apps/web", "apps/mobile", "apps/desktop"];
const root = NodePath.resolve(import.meta.dirname, "..");
let failed = false;

for (const app of APPS) {
  const appDir = NodePath.join(root, app);
  // The gt CLI runs through Node because the `.bin/gt` shim is a shell script Windows cannot spawn.
  const gt = NodeChildProcess.spawnSync(
    process.execPath,
    ["node_modules/gt/bin/main.js", "generate", "--check", "--config", englishOnlyGtConfig(appDir)],
    { cwd: appDir, encoding: "utf8" },
  );
  if (gt.error !== undefined) throw gt.error;
  if (gt.status !== 0) {
    failed = true;
    console.error(`${app}: catalogs are out of date\n${gt.stdout}${gt.stderr}`);
  }

  // The generator parses JSON, which keeps the last value of a duplicate key after a merge.
  const config = JSON.parse(NodeFS.readFileSync(NodePath.join(appDir, "gt.config.json"), "utf8"));
  for (const locale of [config.defaultLocale, ...config.locales]) {
    const file = NodePath.join(appDir, config.files.gt.output.replace("[locale]", locale));
    const seen = new Set<string>();
    for (const [, key = ""] of NodeFS.readFileSync(file, "utf8").matchAll(/^ {2}"([^"]+)":/gm)) {
      if (seen.has(key)) {
        failed = true;
        console.error(`${app}: ${locale}.json has ${key} more than once; keep one entry`);
      }
      seen.add(key);
    }
  }
}

if (failed) {
  console.error(englishOnlyFixHint);
  process.exitCode = 1;
} else {
  console.log(`i18n catalogs match the source in ${APPS.join(", ")}.`);
}
