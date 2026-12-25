import * as NodeServices from "@effect/platform-node/NodeServices";
import { CodexSettings } from "@t3tools/contracts/settings";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import * as CodexSchema from "effect-codex-app-server/schema";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import { checkCodexProviderStatus, codexFundingConfig } from "./CodexProvider.ts";
const encodeProbeAccount = Schema.encodeSync(
  Schema.fromJsonString(CodexSchema.V2GetAccountResponse),
);

const probeUsage = (account: CodexSchema.V2GetAccountResponse, usageReadFails = false) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-codex-usage-probe-" });
    const methodsPath = path.join(directory, "methods.log");
    const binaryPath = writeFakeCli({
      directory,
      name: "codex",
      source: `await import(${JSON.stringify(new URL("./fixtures/codex-usage-probe.mjs", import.meta.url).href)});`,
      env: {
        CODEX_PROBE_ACCOUNT: encodeProbeAccount(account),
        CODEX_PROBE_METHODS: methodsPath,
        CODEX_PROBE_USAGE_ERROR: String(usageReadFails),
      },
    });
    const provider = yield* checkCodexProviderStatus(
      decodeCodexSettings({ binaryPath, homePath: directory }),
      undefined,
      {
        ...process.env,
        T3CODE_CODEX_LAUNCH_ARGS: "",
      },
    );
    const methods = (yield* fs.readFileString(methodsPath)).trim().split("\n");
    return { provider, methods };
  });

const chatgptAccount = {
  account: { type: "chatgpt", email: "test@example.com", planType: "pro" },
  requiresOpenaiAuth: true,
} as const;

const decodeCodexSettings = Schema.decodeSync(CodexSettings);

it("puts explicit credit permission on a custom Codex route only", () => {
  assert.deepStrictEqual(
    codexFundingConfig(
      {
        model_provider: "proxy",
        model_providers: { proxy: { base_url: "https://proxy.example.test/v1" } },
      },
      "allow-credits",
    ),
    { "model_providers.proxy.http_headers.X-T3-Allow-Credits": "1" },
  );
  assert.strictEqual(codexFundingConfig({ model_provider: "openai" }, "allow-credits"), undefined);
});

it.effect.each([
  ["custom providers without an OpenAI account", { account: null, requiresOpenaiAuth: false }],
  ["API-key accounts", { account: { type: "apiKey" }, requiresOpenaiAuth: true }],
] as const)("skips unsupported native usage reads for %s", ([, account]) =>
  Effect.gen(function* () {
    const { provider, methods } = yield* Effect.scoped(probeUsage(account, true));
    assert.equal(provider.status, "ready");
    assert.equal(provider.usageLimits?.unavailable?.reason, "unsupported");
    assert.deepStrictEqual(
      provider.models.map((model) => model.slug),
      ["gpt-test"],
    );
    assert.include(methods, "skills/list");
    assert.notInclude(methods, "account/rateLimits/read");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("still reads native usage for ChatGPT accounts", () =>
  Effect.gen(function* () {
    const { provider, methods } = yield* Effect.scoped(probeUsage(chatgptAccount));
    assert.equal(provider.status, "ready");
    assert.include(methods, "account/rateLimits/read");
    assert.equal(provider.usageLimits?.unavailable, undefined);
    assert.equal(provider.usageLimits?.windows[0]?.usedPercent, 42);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("preserves genuine ChatGPT usage-read failures without losing models or readiness", () =>
  Effect.gen(function* () {
    const { provider, methods } = yield* Effect.scoped(probeUsage(chatgptAccount, true));
    assert.equal(provider.status, "ready");
    assert.include(methods, "account/rateLimits/read");
    assert.deepStrictEqual(
      provider.models.map((model) => model.slug),
      ["gpt-test"],
    );
    assert.equal(provider.usageLimits?.unavailable?.reason, "probeFailed");
    assert.equal(
      provider.usageLimits?.unavailable?.message,
      "Codex could not read usage (JSON-RPC -32600).",
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);
