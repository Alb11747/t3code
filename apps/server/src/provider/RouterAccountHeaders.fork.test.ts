import { assert, it } from "@effect/vitest";

import {
  codexRouterHeaderKeyFromConfig,
  codexRouterHeadersConfig,
} from "./CodexRouterHeaders.fork.ts";
import { routerAccountHeaders } from "./RouterAccountHeaders.fork.ts";

it("sends the thread, its choice and the choice's version", () => {
  assert.deepEqual(routerAccountHeaders(undefined), []);
  assert.deepEqual(routerAccountHeaders({ threadId: "thread-1" }), [
    ["X-T3-Thread-Id", "thread-1"],
  ]);
  // Automatic with a version, so an Automatic override stops once headers catch up.
  assert.deepEqual(routerAccountHeaders({ threadId: "thread-1", version: 1_765_400_000_000 }), [
    ["X-T3-Thread-Id", "thread-1"],
    ["X-T3-Account-Version", "1765400000000"],
  ]);
  assert.deepEqual(
    routerAccountHeaders({ threadId: "thread-1", account: "account-a", wait: true, version: 0 }),
    [
      ["X-T3-Thread-Id", "thread-1"],
      ["X-T3-Account-Version", "0"],
      ["X-T3-Account", "account-a"],
      ["X-T3-Account-Wait", "1"],
    ],
  );
  // A stopped wait names when it waits again; a waiting choice never does.
  const stopped = { threadId: "thread-1", account: "account-a", waitAfter: 1_765_500_000_000 };
  assert.deepInclude(routerAccountHeaders({ ...stopped, wait: false }), [
    "X-T3-Account-Wait-After",
    "1765500000000",
  ]);
  assert.notDeepInclude(routerAccountHeaders({ ...stopped, wait: true }), [
    "X-T3-Account-Wait-After",
    "1765500000000",
  ]);
});

it("gives an unfunded Codex hub thread its account headers without a reload key", () => {
  const account = routerAccountHeaders({ threadId: "thread-1", account: "account-a", version: 5 });
  const synthetic = codexRouterHeadersConfig(
    { openai_base_url: "http://127.0.0.1:8317/v1" },
    null,
    account,
  );
  assert.equal(synthetic?.model_provider, "t3-routed-openai");
  // Only funding and work marks reload a thread; account headers ride along uncompared.
  assert.isNull(codexRouterHeaderKeyFromConfig(synthetic));
  const funded = codexRouterHeadersConfig(
    { openai_base_url: "http://127.0.0.1:8317/v1" },
    "X-T3-Plan-Only",
    account,
  );
  // The provider name follows the key only, so a choice change never renames it.
  assert.equal(funded?.model_provider, "t3-plan-only-openai");
  assert.equal(codexRouterHeaderKeyFromConfig(funded), "X-T3-Plan-Only");
  const named = codexRouterHeadersConfig(
    { model_provider: "hub", model_providers: { hub: { base_url: "http://127.0.0.1:8317/v1" } } },
    null,
    account,
  );
  assert.equal(named?.["model_providers.hub.http_headers.X-T3-Account"], "account-a");
  assert.isNull(codexRouterHeaderKeyFromConfig(named));
  // Nothing to send, or not a custom endpoint: no override at all.
  assert.isUndefined(
    codexRouterHeadersConfig({ openai_base_url: "http://127.0.0.1:8317/v1" }, null),
  );
  assert.isUndefined(
    codexRouterHeadersConfig({ openai_base_url: "https://api.openai.com/v1" }, null, account),
  );
});
