import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import * as ServerSettings from "../serverSettings.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import { expect } from "vite-plus/test";
import * as ServerConfig from "../config.ts";
import * as TextGeneration from "./TextGeneration.ts";
import { CodexTextGenerationRoutingError } from "./CodexTextGeneration.ts";

export function runCodexTextGenerationForkSuite<E, F>({
  layerCodexTextGenerationTest,
  withFakeCodexEnv,
  DEFAULT_TEST_MODEL_SELECTION,
}: {
  layerCodexTextGenerationTest: Layer.Layer<
    NodeServices.NodeServices | ServerConfig.ServerConfig,
    E
  >;
  DEFAULT_TEST_MODEL_SELECTION: ModelSelection;
  withFakeCodexEnv: <A, X, R>(
    input: {
      output: string;
      requireArg?: string;
      forbidArg?: string;
      recordExecPath?: string;
      routingConfig?: Readonly<Record<string, unknown>>;
      readRoutingConfig?: Effect.Effect<
        Readonly<Record<string, unknown>>,
        CodexTextGenerationRoutingError
      >;
    },
    effectFn: (service: TextGeneration.TextGeneration["Service"]) => Effect.Effect<A, X, R>,
  ) => Effect.Effect<
    A,
    F | X,
    Exclude<R, Scope.Scope> | NodeServices.NodeServices | ServerConfig.ServerConfig
  >;
}) {
  const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
  it.layer(layerCodexTextGenerationTest)("CodexTextGeneration", (it) => {
    it.effect("spawns no codex exec when a plan-only routing read fails", () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const recordExecPath = path.join(yield* fs.makeTempDirectoryScoped(), "exec.log");
        const failure = yield* withFakeCodexEnv(
          {
            output: encode({ title: "Wrongly launched" }),
            recordExecPath,
            readRoutingConfig: Effect.fail(
              new CodexTextGenerationRoutingError({ cause: "config/read timed out" }),
            ),
          },
          (service) =>
            service
              .generateThreadTitle({
                cwd: process.cwd(),
                message: "Review the patch.",
                modelSelection: DEFAULT_TEST_MODEL_SELECTION,
              })
              .pipe(Effect.flip),
        );
        expect(failure.detail).toContain("Could not verify Codex routing");
        expect(yield* fs.exists(recordExecPath)).toBe(false);
      }).pipe(Effect.provide(ServerSettings.layerTest({ codexPlanUsageOnly: true }))),
    );

    it.effect("executes credit-enabled text generation after a workspace route lookup fails", () =>
      Effect.gen(function* () {
        const lookup = yield* ThreadUsage.ThreadUsageCheck;
        const title = yield* withFakeCodexEnv(
          {
            output: encode({ title: "Workspace title" }),
            readRoutingConfig: Effect.fail(
              new CodexTextGenerationRoutingError({ cause: "config/read timed out" }),
            ),
          },
          (service) =>
            service.generateThreadTitle({
              cwd: process.cwd(),
              message: "Review this.",
              modelSelection: DEFAULT_TEST_MODEL_SELECTION,
            }),
        ).pipe(
          Effect.provideService(ThreadUsage.ThreadUsageCheck, {
            ...lookup,
            // The launch read failed, so admission can't know the route and admits.
            check: () => Effect.succeed({ status: "unknown", config: null }),
          }),
        );
        expect(title.title).toBe("Workspace title");
      }).pipe(Effect.provide(ServerSettings.layerTest({ codexPlanUsageOnly: false }))),
    );

    it.effect("builds codex exec from funding after a slow routing read", () =>
      Effect.gen(function* () {
        const settings = yield* ServerSettings.ServerSettingsService;
        const title = yield* withFakeCodexEnv(
          {
            output: encode({ title: "Funding refreshed" }),
            forbidArg: 'model_providers.hub.http_headers.X-T3-Plan-Only="1"',
            readRoutingConfig: settings.updateSettings({ codexPlanUsageOnly: false }).pipe(
              Effect.mapError((cause) => new CodexTextGenerationRoutingError({ cause })),
              Effect.as({
                model_provider: "hub",
                model_providers: { hub: { base_url: "https://hub.test/v1" } },
              }),
            ),
          },
          (service) =>
            service.generateThreadTitle({
              cwd: process.cwd(),
              message: "Review the patch.",
              modelSelection: DEFAULT_TEST_MODEL_SELECTION,
            }),
        );
        expect(title.title).toEqual("Funding refreshed");
      }).pipe(Effect.provide(ServerSettings.layerTest({ codexPlanUsageOnly: true }))),
    );

    it.effect.each([
      {
        routingConfig: {
          model_provider: "hub",
          model_providers: { hub: { base_url: "https://hub.test/v1" } },
        },
        requireArg: 'model_providers.hub.http_headers.X-T3-Plan-Only="1"',
      },
      {
        routingConfig: { openai_base_url: "https://hub.test/v1" },
        requireArg:
          'model_providers.t3-plan-only-openai={"name"="OpenAI","base_url"="https://hub.test/v1","wire_api"="responses","requires_openai_auth"=true,"http_headers"={"X-T3-Plan-Only"="1"}}',
      },
    ])(
      "passes the plan-only header to codex exec for $routingConfig",
      ({ routingConfig, requireArg }) =>
        withFakeCodexEnv(
          { output: encode({ title: "Live title" }), routingConfig, requireArg },
          (service) =>
            service.generateThreadTitle({
              cwd: process.cwd(),
              message: "Review the patch.",
              modelSelection: DEFAULT_TEST_MODEL_SELECTION,
            }),
        ).pipe(Effect.provide(ServerSettings.layerTest({ codexPlanUsageOnly: true }))),
    );

    it.effect("passes the credits header to codex exec while the credit block is off", () =>
      withFakeCodexEnv(
        {
          output: encode({ title: "Live title" }),
          routingConfig: {
            model_provider: "hub",
            model_providers: { hub: { base_url: "https://hub.test/v1" } },
          },
          requireArg: 'model_providers.hub.http_headers.X-T3-Allow-Credits="1"',
          forbidArg: 'model_providers.hub.http_headers.X-T3-Plan-Only="1"',
        },
        (service) =>
          service.generateThreadTitle({
            cwd: process.cwd(),
            message: "Review the patch.",
            modelSelection: DEFAULT_TEST_MODEL_SELECTION,
          }),
      ).pipe(
        Effect.provide(
          ServerSettings.layerTest({ codexPlanUsageOnly: true, codexCreditBlockDisabled: true }),
        ),
      ),
    );
  });
}
