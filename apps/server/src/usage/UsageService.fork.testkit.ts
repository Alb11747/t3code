import type { UsageTestLayer } from "./UsageService.test.ts";
import type * as Scope from "effect/Scope";
import { assert, it } from "@effect/vitest";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { UsageSummary, UsageSummaryInput } from "@t3tools/contracts/usage";
import * as Effect from "effect/Effect";
import * as ServerSettings from "../serverSettings.ts";
import * as HubModelAliases from "../provider/HubModelAliases.fork.ts";
import * as UsageService from "./UsageService.ts";

export function runUsageServiceForkSuite({
  setup,
  layerService,
  WINDOW,
  totalOutputTokens,
  encodeUnknownJsonString,
  files,
  join,
}: {
  setup: Effect.Effect<
    {
      transcript: string;
      home: string;
      settings: NonNullable<Parameters<typeof ServerSettings.layerTest>[0]>;
    },
    never,
    Scope.Scope
  >;
  layerService: UsageTestLayer;
  WINDOW: UsageSummaryInput;
  totalOutputTokens: (summary: UsageSummary) => number;
  encodeUnknownJsonString: (value: unknown) => string;
  files: {
    writeFile: (path: string, data: string) => Promise<void>;
    copyFile: (from: string, to: string) => Promise<void>;
    mkdir: (path: string, options: { recursive: true }) => Promise<unknown>;
  };
  join: (...parts: string[]) => string;
}) {
  it.effect("keeps transcript labels when the current hub aliases change", () =>
    Effect.gen(function* () {
      const { transcript, settings, home } = yield* setup;
      const line = (id: number, timestamp: string, model: string) =>
        `${encodeUnknownJsonString({
          type: "assistant",
          timestamp,
          requestId: `req_${id}`,
          sessionId: "session-1",
          message: { id: `msg_${id}`, model, usage: { input_tokens: 10, output_tokens: 1 } },
        })}\n`;
      yield* Effect.promise(() =>
        files.writeFile(
          transcript,
          line(1, "2026-08-01T09:00:00Z", "orbit-short") +
            line(2, "2026-08-01T10:00:00Z", "orbit-2") +
            line(3, "2026-08-01T11:00:00Z", "orbit-short"),
        ),
      );
      const aliases = new Map([
        [ProviderInstanceId.make("claudeAgent"), { "orbit-short": "orbit-2" }],
      ]);

      const { initial, summary, cleared, explicitAlias } = yield* Effect.gen(function* () {
        const service = yield* UsageService.make;
        const hubAliases = yield* HubModelAliases.HubModelAliases;
        const settingsService = yield* ServerSettings.ServerSettingsService;
        const read = { ...WINDOW, maxStaleMs: 60_000 };
        const initial = yield* service.readSummary(read);
        yield* hubAliases.set(aliases);
        const summary = yield* service.readSummary(read);
        yield* hubAliases.set(new Map());
        const cleared = yield* service.readSummary(read);
        yield* settingsService.updateSettings({ usageModelAliases: { "orbit-short": "orbit-2" } });
        const explicitAlias = yield* service.readSummary(read);
        return { initial, summary, cleared, explicitAlias };
      }).pipe(
        Effect.provide(HubModelAliases.layer),
        Effect.scoped,
        Effect.provide(layerService({ prefix: "usage-service-hub-alias-test", home, settings })),
      );

      assert.deepStrictEqual(
        initial.buckets.map(({ model, records }) => ({ model, records })),
        [
          { model: "orbit-2", records: 1 },
          { model: "orbit-short", records: 2 },
        ],
      );
      assert.deepStrictEqual(summary.buckets, initial.buckets);
      assert.deepStrictEqual(cleared.buckets, initial.buckets);
      assert.deepStrictEqual(
        explicitAlias.buckets.map(({ model, records }) => ({ model, records })),
        [{ model: "orbit-2", records: 3 }],
      );
    }),
  );

  it.effect.each(["separate", "shared", "denied native", "disabled native", "reused"] as const)(
    "keeps native Codex usage at its original rate with %s transcript directories",
    (directories) =>
      Effect.gen(function* () {
        const { settings, home } = yield* setup;
        const nativeHome = join(home, "codex");
        const hubHome = directories === "separate" ? join(home, "codex-hub") : nativeHome;
        const native = ProviderInstanceId.make("codex");
        const hub = directories === "reused" ? native : ProviderInstanceId.make("codex-hub");
        const write = async (
          root: string,
          id: string,
          provider: string,
          model: string,
          timestamp: string,
        ) => {
          const dir = join(root, "sessions");
          await files.mkdir(dir, { recursive: true });
          const entries = [
            { type: "session_meta", payload: { id, model_provider: provider } },
            { type: "turn_context", payload: { model } },
            {
              type: "event_msg",
              timestamp,
              payload: {
                type: "token_count",
                info: { last_token_usage: { input_tokens: 0, output_tokens: 1 } },
              },
            },
          ];
          await files.writeFile(
            join(dir, `${id}.jsonl`),
            entries.map((entry) => encodeUnknownJsonString(entry)).join("\n") + "\n",
          );
        };
        yield* Effect.promise(async () => {
          await Promise.all([
            write(nativeHome, "native-request", "openai", "fixture-model", "2026-08-01T11:00:00Z"),
            write(hubHome, "hub-target", "custom", "fixture-target", "2026-08-01T10:00:00Z"),
            write(hubHome, "hub-request", "custom", "fixture-model", "2026-08-01T12:00:00Z"),
          ]);
          if (directories === "separate") {
            await files.copyFile(
              join(nativeHome, "sessions", "native-request.jsonl"),
              join(hubHome, "sessions", "copied-native-request.jsonl"),
            );
          }
        });

        const summary = yield* Effect.gen(function* () {
          const aliases = yield* HubModelAliases.HubModelAliases;
          yield* aliases.set(new Map([[hub, { "fixture-model": "fixture-target" }]]));
          const service = yield* UsageService.make;
          return yield* service.readSummary(WINDOW);
        }).pipe(
          Effect.provide(HubModelAliases.layer),
          Effect.scoped,
          Effect.provide(
            layerService({
              prefix: "usage-service-hub-alias-source-test",
              home,
              ratesDocument: {
                "fixture-model": { input_cost_per_token: 1, output_cost_per_token: 1 },
                "fixture-target": { input_cost_per_token: 10, output_cost_per_token: 10 },
              },
              settings: {
                ...settings,
                providerInstances: {
                  ...settings.providerInstances,
                  [native]: {
                    driver: ProviderDriverKind.make("codex"),
                    config: { homePath: nativeHome },
                    ...(directories === "denied native" ? { usageAccess: "denied" as const } : {}),
                    ...(directories === "disabled native" ? { enabled: false } : {}),
                  },
                  ...(directories === "reused"
                    ? {}
                    : {
                        [hub]: {
                          driver: ProviderDriverKind.make("codex"),
                          config: { homePath: hubHome },
                        },
                      }),
                },
              },
            }),
          ),
        );
        const totalsFor = (model: string) =>
          summary.buckets
            .filter((bucket) => bucket.model === model)
            .reduce(
              (totals, bucket) => ({
                records: totals.records + bucket.records,
                costUsd: totals.costUsd + bucket.costUsd,
              }),
              { records: 0, costUsd: 0 },
            );
        assert.deepStrictEqual(totalsFor("fixture-model"), { records: 2, costUsd: 2 });
        assert.deepStrictEqual(totalsFor("fixture-target"), { records: 1, costUsd: 10 });
        assert.strictEqual(totalOutputTokens(summary), 3);
      }),
  );
}
