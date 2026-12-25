import * as NodeUtil from "node:util";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ClaudeSettings } from "@t3tools/contracts/settings";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  keepsEveryObject,
  maskPrompt,
  parsePromptReply,
  promptObjectLegend,
  restorePrompt,
} from "@t3tools/shared/promptAssist.fork";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as ServerConfig from "../../apps/server/src/config.ts";
import { makeClaudeTextGeneration } from "../../apps/server/src/textGeneration/ClaudeTextGeneration.ts";
import { buildPromptCleanupPrompt } from "../../apps/server/src/textGeneration/PromptCleanup.fork.ts";
import { type Case, cases } from "./cases.ts";

const { values } = NodeUtil.parseArgs({
  options: {
    out: { type: "string" },
    model: { type: "string", default: "claude-haiku-5-5" },
    case: { type: "string" },
    samples: { type: "string", default: "3" },
  },
});
const { out, model } = values;
const samples = Number(values.samples);
const wanted = values.case?.split(",");
const fixtures = cases.filter(({ id }) => !wanted || wanted.includes(id));
if (!out || !fixtures.length || !Number.isSafeInteger(samples) || samples < 1) {
  throw new Error("Use --out <directory> [--model <id>] [--case <ids>] [--samples <count>].");
}

const MARK = "k3f9qz";

/** What is wrong with a reply, empty when nothing is. */
function problems(fixture: Case, masked: ReturnType<typeof maskPrompt>, reply: string) {
  const parsed = parsePromptReply(reply, MARK);
  if (parsed === null) return { text: reply, failures: ["no draft in the reply"] };
  const text = restorePrompt(masked, parsed.draft, parsed.comments, ({ source }) => source);
  return {
    text,
    note: parsed.note,
    suggestion: parsed.suggestion,
    failures: [
      ...(keepsEveryObject(masked, parsed.draft) ? [] : ["a protected object changed"]),
      ...fixture.keeps.filter((pattern) => !pattern.test(text)).map((p) => `missing ${p}`),
      ...fixture.lacks.filter((pattern) => pattern.test(text)).map((p) => `has ${p}`),
      ...(fixture.note === "none" && parsed.note !== null ? ["an unneeded note"] : []),
      ...(fixture.note === "expected" && parsed.note === null ? ["no note"] : []),
    ],
  };
}

const decodeSettings = Schema.decodeEffect(ClaudeSettings);
const encodeRows = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
await Effect.runPromise(
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-prompt-cleanup-eval-" });
    const service = yield* makeClaudeTextGeneration(yield* decodeSettings({}));
    const runs = fixtures.flatMap((fixture) =>
      Array.from({ length: samples }, (_, index) => ({ fixture, sample: index + 1 })),
    );
    const results = yield* Effect.forEach(
      runs,
      Effect.fnUntraced(function* ({ fixture, sample }) {
        const masked = maskPrompt(fixture.draft, { protectCode: true });
        const generated = yield* service
          .generateTranscriptionPostProcessing({
            cwd,
            prompt: buildPromptCleanupPrompt({
              instructions: "",
              text: masked.text,
              objects: promptObjectLegend(masked.objects),
              dictionary: fixture.dictionary ?? [],
              chat: fixture.chat ?? "",
              mark: MARK,
            }),
            modelSelection: { instanceId: ProviderInstanceId.make("claude"), model },
            plainReply: true,
          })
          .pipe(Effect.result);
        const graded = Result.isSuccess(generated)
          ? problems(fixture, masked, generated.success.transcription)
          : { failures: [generated.failure.message] };
        yield* Effect.log(
          `${fixture.id} #${sample}: ${graded.failures.length ? graded.failures.join("; ") : "pass"}`,
        );
        return { id: fixture.id, sample, model, draft: fixture.draft, ...graded };
      }),
      { concurrency: 4 },
    );
    for (const { id } of fixtures) {
      const rows = results.filter((row) => row.id === id);
      const passed = rows.filter(({ failures }) => failures.length === 0).length;
      yield* Effect.log(`${passed * 2 > rows.length ? "PASS" : "FAIL"} ${id} ${passed}/${samples}`);
    }
    yield* fs.makeDirectory(out, { recursive: true });
    yield* fs.writeFileString(path.join(out, "results.json"), yield* encodeRows(results));
  }).pipe(
    Effect.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-prompt-cleanup-eval-state-" }).pipe(
        Layer.provideMerge(
          Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer),
        ),
      ),
    ),
    Effect.scoped,
  ),
);
