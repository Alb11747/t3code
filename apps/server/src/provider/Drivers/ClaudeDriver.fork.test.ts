import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { ClaudeSettings } from "@t3tools/contracts/settings";
import { MessageId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as ProviderLatestVersions from "@t3tools/provider-core/server/ProviderLatestVersions";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";

import * as ServerConfig from "../../config.ts";
import * as ClaudeAdapterSupport from "../../orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import * as PortScanner from "../../preview/PortScanner.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as ClaudeKeepWarm from "../ClaudeKeepWarm.fork.ts";
import * as ModelManifest from "../ModelManifest.ts";
import * as ProviderInstallationGate from "../ProviderInstallationGate.ts";
import * as ResetCreditCoordinator from "../resetCreditCoordinator.ts";
import { ClaudeDriver } from "./ClaudeDriver.ts";

const ROUTER = "https://router.test";
const decodeClaudeSettings = Schema.decodeSync(ClaudeSettings);

const layerTest = Layer.mergeAll(
  TestProviderHost.layer({ runBackgroundWork: false }),
  ServerConfig.layerTest(process.cwd(), { prefix: "t3-claude-driver-" }),
  ServerSettings.layerTest(),
  ModelManifest.layerTest,
  ResetCreditCoordinator.layerTest,
  ProviderLatestVersions.layer,
  McpProviderSessions.layer,
  ProviderInstallationGate.layer,
  IdAllocator.layer,
  ClaudeAdapterSupport.layerQueryRunner.pipe(Layer.provide(PortScanner.layerTest)),
  Layer.succeed(ClaudeKeepWarm.ClaudeKeepWarm, {
    register: () => Effect.void,
    find: () => Effect.succeed(null),
    forget: Effect.void,
    idleCompactionSupport: (url) => Effect.succeed(url === ROUTER ? "deadline" : null),
    endpointReachable: (url) => Effect.succeed(url === ROUTER),
  }),
).pipe(
  Layer.provideMerge(
    Layer.succeed(
      ProviderEventLoggers.ProviderEventLoggers,
      ProviderEventLoggers.NoOpProviderEventLoggers,
    ),
  ),
  Layer.provideMerge(
    Layer.succeed(
      HttpClient.HttpClient,
      HttpClient.make(() => Effect.die("A disabled Claude must not make an HTTP request")),
    ),
  ),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

// Incident: from Dec 20 to Dec 23, 2026, no idle Claude thread (such as thread 061baef9) compacted
// before its cache expired. The lazy adapter dropped the router check, so each compaction was
// refused as "A warm-only router could not be verified" without asking the router.
it.effect("asks the router for idle compaction and outage recovery before any session opens", () =>
  Effect.gen(function* () {
    const homePath = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    const { orchestrationAdapter: adapter } = yield* ClaudeDriver.create({
      instanceId: ProviderInstanceId.make("claudeAgent"),
      displayName: undefined,
      accentColor: undefined,
      environment: [{ name: "ANTHROPIC_BASE_URL", value: ROUTER, sensitive: false }],
      enabled: false,
      config: decodeClaudeSettings({ homePath }),
    });
    const route = yield* adapter.idleCompactionRouting!({
      cwd: null,
      messageId: MessageId.make("idle-compact"),
    });
    assert.strictEqual(route, "warmOnlyRouter");
    assert.isTrue(yield* adapter.checkEndpointReachable!({ cwd: null }));
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);
