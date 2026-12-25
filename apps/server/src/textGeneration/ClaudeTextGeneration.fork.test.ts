import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ClaudeSettings } from "@t3tools/contracts/settings";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import {
  SYNTHETIC_CLAUDE_MODEL_CATALOG,
  SYNTHETIC_CLAUDE_STANDARD_MODEL,
} from "../provider/ClaudeModelCatalog.testFixtures.ts";
import { makeClaudeTextGeneration } from "./ClaudeTextGeneration.ts";

const decodeSettings = Schema.decodeSync(ClaudeSettings);

const plainReply = Effect.fnUntraced(function* (output: unknown) {
  const fs = yield* FileSystem.FileSystem;
  const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3code-claude-plain-" });
  writeFakeCli({
    directory,
    name: "claude",
    platform: yield* HostProcess.Platform,
    source: `process.stdin.resume();
process.stdin.on("end", () => {
  if (process.argv.includes("--json-schema")) process.exit(3);
  process.stdout.write(${JSON.stringify(JSON.stringify(output))});
});
`,
  });
  const separator = (yield* HostProcess.isWindows) ? ";" : ":";
  const environment = yield* HostProcess.Environment;
  const service = yield* makeClaudeTextGeneration(
    decodeSettings({}),
    { ...environment, PATH: `${directory}${separator}${environment.PATH ?? ""}` },
    Effect.succeed(SYNTHETIC_CLAUDE_MODEL_CATALOG),
  );
  return yield* service
    .generateTranscriptionPostProcessing({
      cwd: directory,
      prompt: "Clean up",
      modelSelection: {
        instanceId: ProviderInstanceId.make("claudeAgent"),
        model: SYNTHETIC_CLAUDE_STANDARD_MODEL,
      },
      plainReply: true,
    })
    .pipe(
      Effect.map(({ transcription }) => transcription),
      Effect.catch(({ detail }) => Effect.succeed({ detail })),
    );
});

it.effect("reads a plain reply without a schema, and reports an error or empty result", () =>
  Effect.gen(function* () {
    const result = { type: "result", is_error: false, result: "<draft-a>Hi</draft-a>\n" };
    expect(yield* plainReply(result)).toBe("<draft-a>Hi</draft-a>");
    expect(yield* plainReply([{ type: "system" }, result])).toBe("<draft-a>Hi</draft-a>");
    // The CLI can report an API error and still exit with 0.
    expect(yield* plainReply({ ...result, is_error: true, result: "API Error: 529" })).toEqual({
      detail: "API Error: 529",
    });
    expect(yield* plainReply({ ...result, result: " " })).toEqual({
      detail: "Claude returned an empty reply.",
    });
  }).pipe(
    Effect.scoped,
    Effect.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3code-claude-plain-state-" }).pipe(
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
  ),
);
