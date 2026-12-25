import { assert, describe, it } from "@effect/vitest";
import type * as CodexClient from "effect-codex-app-server/client";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import { codexPromptPredictionEnabled } from "@t3tools/contracts/codexPromptPrediction.fork";
import { withoutLiveProviderConfig } from "@t3tools/contracts/liveProviderConfig.fork";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import {
  codexComposerPredictionSetting,
  isDirectUserPrompt,
  makeCodexComposerPredictions,
  makeCodexComposerPredictor,
} from "./CodexComposerPredictions.fork.ts";

const sse = (text: string, terminal = "response.completed") =>
  [
    { type: "response.output_text.delta", delta: text.slice(0, 8) },
    { type: "response.output_text.delta", delta: text.slice(8) },
    { type: terminal },
  ]
    .map((event) => `data: ${JSON.stringify(event)}\r\n\r\n`)
    .join("");

const turnListRequests: Array<unknown> = [];

function clientFor(
  config: Schema.Json,
  chatGpt = true,
  messages: ReadonlyArray<Schema.Json> = [],
  // Newest first, as thread/turns/list returns them with sortDirection "desc".
  turns: ReadonlyArray<{ readonly items: ReadonlyArray<Schema.Json> }> = [{ items: messages }],
) {
  // Test boundary: the app-server's generated request API is generic by method.
  const request = ((method: string, params: unknown) => {
    if (method === "getAuthStatus")
      return Effect.succeed({
        authMethod: chatGpt ? "chatgpt" : "apikey",
        authToken: "chatgpt-token",
      });
    if (method === "config/read") return Effect.succeed({ config });
    if (method === "thread/turns/list") {
      turnListRequests.push(params);
      return Effect.succeed({ data: turns });
    }
    return Effect.die(`unexpected app-server request ${method}`);
  }) as CodexClient.CodexAppServerClient["Service"]["request"];
  return {
    request,
    raw: {
      request: () =>
        Effect.succeed({
          workspaceRouting: {
            backendOrigin: "https://chatgpt.example",
            chatgptAccountId: "account",
          },
        }),
    },
  };
}

const requestInput = {
  environment: { PROXY_TOKEN: "environment-token" },
  allowCredits: false,
  nativeThreadId: "native-thread",
  model: "test-model",
  turnId: "prediction-turn",
};

describe("Codex composer predictions", () => {
  it.effect.each([
    {
      provider: {
        base_url: "https://proxy.example/v1/",
        experimental_bearer_token: "proxy-token",
        http_headers: { "x-proxy": "custom" },
      },
      token: "proxy-token",
      allowCredits: false,
    },
    {
      provider: { base_url: "https://proxy.example/v1", env_key: "PROXY_TOKEN" },
      token: "environment-token",
      allowCredits: true,
    },
    {
      provider: { base_url: "https://proxy.example/v1", requires_openai_auth: true },
      token: "chatgpt-token",
      allowCredits: false,
    },
    { provider: null, token: "chatgpt-token", allowCredits: true },
  ])("routes generation and authentication for $token", ({ provider, token, allowCredits }) =>
    Effect.gen(function* () {
      const requests: string[] = [];
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          requests.push(request.url);
          if (request.method === "GET") {
            assert.equal(request.headers.authorization, "Bearer chatgpt-token");
            assert.equal(request.headers["chatgpt-account-id"], "account");
            return HttpClientResponse.fromWeb(
              request,
              Response.json({
                is_enabled: true,
                prompt: "Predict",
                prediction_reasoning_effort: "high",
              }),
            );
          }
          assert.equal(
            request.url,
            provider
              ? "https://proxy.example/v1/responses"
              : "https://chatgpt.example/backend-api/codex/responses",
          );
          assert.equal(request.headers.authorization, `Bearer ${token}`);
          assert.equal(request.headers["chatgpt-account-id"], provider ? undefined : "account");
          assert.equal(
            request.headers["x-t3-allow-credits"],
            provider && allowCredits ? "1" : undefined,
          );
          if (provider && "http_headers" in provider)
            assert.equal(request.headers["x-proxy"], "custom");
          assert.equal(request.body._tag, "Uint8Array");
          if (request.body._tag === "Uint8Array") {
            const body = JSON.parse(new TextDecoder().decode(request.body.body));
            assert.equal(body.model, "test-model");
            assert.equal(body.reasoning.effort, "high");
            assert.equal(
              body.client_metadata.ws_request_header_x_openai_internal_codex_responses_lite,
              "true",
            );
            assert.equal(
              JSON.parse(body.client_metadata["x-codex-turn-metadata"]).thread_source,
              "composer_predictions",
            );
            assert.deepEqual(
              body.input.slice(0, -1).map((item: { role: string }) => item.role),
              ["user", "assistant"],
            );
          }
          return HttpClientResponse.fromWeb(
            request,
            new Response(sse('{"suggestion":"  Add tests  "}')),
          );
        }),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      const input = {
        ...requestInput,
        allowCredits,
        client: clientFor(
          provider ? { model_provider: "proxy", model_providers: { proxy: provider } } : {},
          true,
          [
            {
              type: "userMessage",
              content: [
                { type: "text", text: "Implement" },
                { type: "image", url: "ignored" },
              ],
            },
            { type: "reasoning", text: "hidden" },
            { type: "agentMessage", text: "Done" },
          ],
        ),
      };
      assert.equal(yield* predictions.predict(input), "Add tests");
      assert.equal(yield* predictions.predict(input), "Add tests");
      assert.lengthOf(
        requests.filter((url) => url.endsWith("/config")),
        1,
      );
      yield* TestClock.adjust("5 minutes");
      assert.equal(yield* predictions.predict(input), "Add tests");
      assert.lengthOf(
        requests.filter((url) => url.endsWith("/config")),
        2,
      );
    }),
  );

  it.effect.each([
    {
      config: { model_provider: "unsupported" },
      prediction: { is_enabled: true, prompt: "Predict" },
      chatGpt: true,
    },
    {
      config: {},
      prediction: { is_enabled: true, prompt: "Predict", unsupported_models: ["test-model"] },
      chatGpt: true,
    },
    { config: {}, prediction: { is_enabled: false, prompt: "Predict" }, chatGpt: true },
    { config: {}, prediction: { is_enabled: true }, chatGpt: true },
    { config: {}, prediction: { is_enabled: true, prompt: "Predict" }, chatGpt: false },
  ])("skips unavailable predictions %#", ({ config, prediction, chatGpt }) =>
    Effect.gen(function* () {
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          assert.equal(request.method, "GET", "No generation when unavailable");
          return HttpClientResponse.fromWeb(request, Response.json(prediction));
        }),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      assert.isNull(
        yield* predictions.predict({ ...requestInput, client: clientFor(config, chatGpt) }),
      );
    }),
  );

  it.effect.each([
    { stream: sse('{"suggestion":" Next "}'), expected: "Next" },
    { stream: sse('{"suggestion":null}'), expected: null },
    { stream: sse('{"suggestion":"  "}'), expected: null },
    { stream: sse("not JSON"), expected: null },
    { stream: sse('{"suggestion":42}'), expected: null },
    { stream: sse('{"suggestion":"Next","extra":true}'), expected: null },
    { stream: sse('{"suggestion":"Next"}', "response.failed"), expected: null },
    { stream: "event: error\ndata: {}\n\n", expected: null },
    { stream: "data: not JSON\n\n", expected: null },
    { stream: 'data: {"type":"response.output_text.delta","delta":"{}"}\n\n', expected: null },
  ])("handles streaming output %#", ({ stream, expected }) =>
    Effect.gen(function* () {
      const http = HttpClient.make((request) =>
        Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            request.method === "GET"
              ? Response.json({ is_enabled: true, prompt: "Predict" })
              : new Response(
                  new ReadableStream({
                    start(controller) {
                      const bytes = new TextEncoder().encode(stream);
                      for (let i = 0; i < bytes.length; i += 7)
                        controller.enqueue(bytes.slice(i, i + 7));
                      controller.close();
                    },
                  }),
                ),
          ),
        ),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      assert.equal(
        yield* predictions.predict({ ...requestInput, client: clientFor({}) }),
        expected,
      );
    }),
  );

  it.effect("bounds visible conversation context without including tool or reasoning text", () =>
    Effect.gen(function* () {
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          if (request.method === "GET")
            return HttpClientResponse.fromWeb(
              request,
              Response.json({ is_enabled: true, prompt: "Predict" }),
            );
          assert.equal(request.body._tag, "Uint8Array");
          if (request.body._tag === "Uint8Array") {
            const body = JSON.parse(new TextDecoder().decode(request.body.body));
            const history = body.input.slice(0, -1);
            assert.lengthOf(history, 12);
            assert.equal(history[0].content[0].text.slice(0, 2), "18");
            assert.isAtMost(
              history.reduce(
                (total: number, item: { content: Array<{ text: string }> }) =>
                  total + item.content[0]!.text.length,
                0,
              ),
              24_000,
            );
          }
          return HttpClientResponse.fromWeb(request, new Response(sse('{"suggestion":null}')));
        }),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      const messages = Array.from({ length: 30 }, (_, i) => ({
        type: "agentMessage",
        text: String(i).padStart(2, "0") + "x".repeat(1998),
      }));
      yield* predictions.predict({ ...requestInput, client: clientFor({}, true, messages) });
    }),
  );

  it.effect.each(["config", "generation"])("returns no prediction on %s HTTP failure", (stage) =>
    Effect.gen(function* () {
      let generated = 0;
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          if (request.method === "POST") generated++;
          return HttpClientResponse.fromWeb(
            request,
            request.method === "GET" && stage === "generation"
              ? Response.json({ is_enabled: true, prompt: "Predict" })
              : new Response(null, { status: 503 }),
          );
        }),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      assert.isNull(yield* predictions.predict({ ...requestInput, client: clientFor({}) }));
      assert.equal(generated, stage === "generation" ? 1 : 0);
    }),
  );

  it.effect("stops an unfinished response after thirty seconds", () =>
    Effect.gen(function* () {
      const requested = yield* Deferred.make<void>();
      let cancelled = false;
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          if (request.method === "GET")
            return HttpClientResponse.fromWeb(
              request,
              Response.json({ is_enabled: true, prompt: "Predict" }),
            );
          Deferred.doneUnsafe(requested, Effect.void);
          return HttpClientResponse.fromWeb(
            request,
            new Response(
              new ReadableStream({
                cancel() {
                  cancelled = true;
                },
              }),
            ),
          );
        }),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      const fiber = yield* predictions
        .predict({ ...requestInput, client: clientFor({}) })
        .pipe(Effect.forkChild);
      yield* Deferred.await(requested);
      yield* TestClock.adjust("30 seconds");
      assert.isNull(yield* Fiber.join(fiber));
      assert.isTrue(cancelled);
    }),
  );

  it.effect("drops a prediction that a newer one on the same thread overtook", () =>
    Effect.gen(function* () {
      const firstRequested = yield* Deferred.make<void>();
      let releaseFirst!: () => void;
      const firstReleased = new Promise<void>((resolve) => {
        releaseFirst = resolve;
      });
      let generations = 0;
      const fetch: typeof globalThis.fetch = async (_url, init) => {
        if (init?.method === "GET") return Response.json({ is_enabled: true, prompt: "Predict" });
        generations++;
        if (generations === 1) {
          Deferred.doneUnsafe(firstRequested, Effect.void);
          await firstReleased;
          return new Response(sse('{"suggestion":"Stale"}'));
        }
        return new Response(sse('{"suggestion":"Fresh"}'));
      };
      const { turnId: _, ...request } = requestInput;
      const input = { ...request, client: clientFor({}) };
      yield* Effect.gen(function* () {
        const predictor = yield* makeCodexComposerPredictor;
        const first = yield* predictor.predict(input).pipe(Effect.forkChild);
        yield* Deferred.await(firstRequested);
        assert.equal(yield* predictor.predict(input), "Fresh");
        releaseFirst();
        assert.isNull(yield* Fiber.join(first));
        assert.equal(
          yield* predictor.predict({ ...input, nativeThreadId: "other-thread" }),
          "Fresh",
          "Other threads are independent",
        );
      }).pipe(Effect.provideService(FetchHttpClient.Fetch, fetch));
    }).pipe(Effect.provide(NodeCrypto.layer)),
  );

  it.each([
    { message: { createdBy: "user", creationSource: "web" }, direct: true },
    { message: { createdBy: "user", creationSource: "mobile" }, direct: true },
    { message: { createdBy: "agent", creationSource: "mcp" }, direct: false },
    { message: { createdBy: "agent", creationSource: "provider" }, direct: false },
    { message: { createdBy: "system", creationSource: "server" }, direct: false },
    {
      message: { createdBy: "user", creationSource: "web", scheduledTaskId: "task" },
      direct: false,
    },
  ] as const)("predicts only after direct user prompts %#", ({ message, direct }) => {
    assert.equal(
      isDirectUserPrompt(message as unknown as Parameters<typeof isDirectUserPrompt>[0]),
      direct,
    );
  });

  it("enables the client subscription only for an enabled Codex instance with the setting", () => {
    const on = { driver: "codex", config: { promptSuggestions: true } };
    assert.isTrue(codexPromptPredictionEnabled({ providerInstances: { codex: on } }));
    assert.isFalse(
      codexPromptPredictionEnabled({ providerInstances: { codex: { ...on, enabled: false } } }),
    );
    assert.isFalse(
      codexPromptPredictionEnabled({ providerInstances: { claude: { ...on, driver: "claude" } } }),
    );
    assert.isFalse(
      codexPromptPredictionEnabled({ providerInstances: { codex: { driver: "codex" } } }),
    );
  });

  it.effect("refreshes the ChatGPT token only after a 401, and retries once", () =>
    Effect.gen(function* () {
      const refreshes: Array<unknown> = [];
      let generations = 0;
      const base = clientFor({});
      const client = {
        ...base,
        request: ((method: string, params: { refreshToken?: boolean }) =>
          method === "getAuthStatus"
            ? Effect.sync(() => {
                refreshes.push(params.refreshToken);
                return {
                  authMethod: "chatgpt",
                  authToken: params.refreshToken ? "fresh-token" : "stale-token",
                };
              })
            : base.request(method as never, params as never)) as typeof base.request,
      };
      const requests: Array<{ method: string; headers: Record<string, string | undefined> }> = [];
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          requests.push({ method: request.method, headers: request.headers });
          if (request.headers.authorization !== "Bearer fresh-token")
            return HttpClientResponse.fromWeb(request, new Response(null, { status: 401 }));
          if (request.method === "GET")
            return HttpClientResponse.fromWeb(
              request,
              Response.json({ is_enabled: true, prompt: "Predict" }),
            );
          generations++;
          return HttpClientResponse.fromWeb(request, new Response(sse('{"suggestion":"Next"}')));
        }),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      assert.equal(yield* predictions.predict({ ...requestInput, client }), "Next");
      assert.deepEqual(refreshes, [false, true]);
      assert.equal(generations, 1);
      const generation = requests.find((request) => request.method === "POST")!;
      assert.isUndefined(generation.headers["x-openai-internal-codex-responses-lite"]);
      assert.equal(generation.headers.session_id, "native-thread");
      assert.equal(
        JSON.parse(generation.headers["x-codex-turn-metadata"]!).thread_source,
        "composer_predictions",
      );
    }),
  );

  it.effect("gives up after one refreshed retry", () =>
    Effect.gen(function* () {
      const refreshes: Array<unknown> = [];
      const base = clientFor({});
      const client = {
        ...base,
        request: ((method: string, params: { refreshToken?: boolean }) => {
          if (method === "getAuthStatus") refreshes.push(params.refreshToken);
          return base.request(method as never, params as never);
        }) as typeof base.request,
      };
      const http = HttpClient.make((request) =>
        Effect.succeed(HttpClientResponse.fromWeb(request, new Response(null, { status: 401 }))),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      assert.isNull(yield* predictions.predict({ ...requestInput, client }));
      assert.deepEqual(refreshes, [false, true]);
    }),
  );

  it.effect("reads the instance switch live from settings", () =>
    Effect.gen(function* () {
      const read = (providerInstances: Record<string, unknown> | "unreadable", fallback: boolean) =>
        codexComposerPredictionSetting(
          {
            getSettings:
              providerInstances === "unreadable"
                ? Effect.fail("unreadable")
                : Effect.succeed({ providerInstances: providerInstances as never }),
          },
          "codex",
          fallback,
        );
      assert.isTrue(
        yield* read({ codex: { driver: "codex", config: { promptSuggestions: true } } }, false),
      );
      assert.isFalse(
        yield* read({ codex: { driver: "codex", config: {} } }, true),
        "A saved instance without the key is off",
      );
      assert.isTrue(yield* read({}, true), "No entry keeps the built value");
      assert.isTrue(yield* read("unreadable", true));
      assert.isTrue(yield* codexComposerPredictionSetting(undefined, "codex", true));
    }),
  );

  // Cache-miss regression: on Dec 9, 2026 an agent set claudeAgent steerDelivery through
  // t3_settings_update on the PC, which rebuilt the instance and interrupted live Claude turns.
  it("leaves only live-read config keys out of the instance rebuild comparison", () => {
    const on = { driver: "codex", config: { promptSuggestions: true, launchArgs: "--x" } };
    assert.deepEqual<unknown>(withoutLiveProviderConfig(on), {
      driver: "codex",
      config: { launchArgs: "--x" },
    });
    assert.deepEqual<unknown>(
      withoutLiveProviderConfig({ ...on, config: { ...on.config, promptSuggestions: false } }),
      withoutLiveProviderConfig({ driver: "codex", config: { launchArgs: "--x" } }),
    );
    assert.deepEqual<unknown>(
      withoutLiveProviderConfig({ driver: "codex", config: { promptSuggestions: true } }),
      { driver: "codex" },
      "Matches a default instance that has no config",
    );
    const claude = { driver: "claudeAgent", config: { promptSuggestions: true } };
    assert.strictEqual(withoutLiveProviderConfig(claude), claude);
    assert.deepEqual<unknown>(
      withoutLiveProviderConfig({
        driver: "claudeAgent",
        config: { steerDelivery: "toolBoundary", idleCompaction: "off", launchArgs: "--x" },
      }),
      { driver: "claudeAgent", config: { launchArgs: "--x" } },
      "Claude steer delivery and idle compaction do not restart running turns",
    );
  });

  it.effect("does not refresh the ChatGPT token for a proxy key's 401", () =>
    Effect.gen(function* () {
      const refreshes: Array<unknown> = [];
      const base = clientFor({
        model_provider: "proxy",
        model_providers: {
          proxy: { base_url: "https://proxy.example/v1", experimental_bearer_token: "bad-key" },
        },
      });
      const client = {
        ...base,
        request: ((method: string, params: { refreshToken?: boolean }) => {
          if (method === "getAuthStatus") refreshes.push(params.refreshToken);
          return base.request(method as never, params as never);
        }) as typeof base.request,
      };
      const http = HttpClient.make((request) =>
        Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            request.method === "GET"
              ? Response.json({ is_enabled: true, prompt: "Predict" })
              : new Response(null, { status: 401 }),
          ),
        ),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      assert.isNull(yield* predictions.predict({ ...requestInput, client }));
      assert.deepEqual(refreshes, [false]);
    }),
  );

  it.effect("reads only the newest page of turns, oldest message first", () =>
    Effect.gen(function* () {
      let history: Array<string> = [];
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          if (request.method === "GET")
            return HttpClientResponse.fromWeb(
              request,
              Response.json({ is_enabled: true, prompt: "Predict" }),
            );
          if (request.body._tag === "Uint8Array") {
            const body = JSON.parse(new TextDecoder().decode(request.body.body));
            history = body.input
              .slice(0, -1)
              .map((item: { content: Array<{ text: string }> }) => item.content[0]!.text);
          }
          return HttpClientResponse.fromWeb(request, new Response(sse('{"suggestion":null}')));
        }),
      );
      const predictions = yield* makeCodexComposerPredictions.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
      );
      const turn = (n: number) => ({
        items: [
          { type: "userMessage", content: [{ type: "text", text: `ask ${n}` }] },
          { type: "agentMessage", text: `reply ${n}` },
        ],
      });
      turnListRequests.length = 0;
      yield* predictions.predict({
        ...requestInput,
        client: clientFor({}, true, [], [turn(2), turn(1)]),
      });
      assert.deepEqual(turnListRequests, [
        { threadId: "native-thread", limit: 10, sortDirection: "desc", itemsView: "summary" },
      ]);
      assert.deepEqual(history, ["ask 1", "reply 1", "ask 2", "reply 2"]);
    }),
  );
});
