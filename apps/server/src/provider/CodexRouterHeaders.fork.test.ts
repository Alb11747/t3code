import { assert, it } from "@effect/vitest";

import {
  codexKeysDifferOnlyInMarks,
  codexRouterHeaderKey,
  codexRouterHeaderKeyFromConfig,
  codexRouterHeadersConfig,
  codexThreadRoute,
} from "./CodexRouterHeaders.fork.ts";

it("sends T3's router marks only to a custom Codex endpoint", () => {
  const key = codexRouterHeaderKey({
    planUsageOnly: true,
    routerDelegate: true,
    routerWorker: true,
  });
  assert.equal(key, "X-T3-Plan-Only,X-T3-Router-Delegate,X-T3-Router-Worker");
  assert.isNull(codexRouterHeaderKey({}));
  assert.deepEqual(codexThreadRoute({}, null).providerOverride, {});
  assert.deepEqual(codexThreadRoute({}, key).providerOverride, {});

  // The built-in provider ID is reserved, so the hub URL moves to a synthetic provider.
  const synthetic = codexRouterHeadersConfig({ openai_base_url: "http://127.0.0.1:8317/v1" }, key!);
  assert.equal(codexRouterHeaderKeyFromConfig(synthetic), key);
  const named = codexRouterHeadersConfig(
    {
      model_provider: "hub",
      model_providers: { hub: { base_url: "http://127.0.0.1:8317/v1" } },
    },
    key!,
  );
  assert.equal(codexRouterHeaderKeyFromConfig(named), key);

  assert.isUndefined(codexRouterHeadersConfig({}, key!));
  assert.isUndefined(
    codexRouterHeadersConfig({ openai_base_url: "https://api.openai.com/v1" }, key!),
  );
});

it("tells work-mark changes from funding changes", () => {
  const delegate = "X-T3-Router-Delegate,X-T3-Router-Worker";
  assert.isTrue(codexKeysDifferOnlyInMarks(delegate, "X-T3-Router-Worker"));
  assert.isTrue(codexKeysDifferOnlyInMarks(delegate, null));
  assert.isTrue(codexKeysDifferOnlyInMarks("X-T3-Plan-Only", "X-T3-Plan-Only,X-T3-Router-Worker"));
  assert.isFalse(codexKeysDifferOnlyInMarks("X-T3-Allow-Credits", "X-T3-Plan-Only"));
  assert.isFalse(
    codexKeysDifferOnlyInMarks("X-T3-Allow-Credits,X-T3-Router-Worker", "X-T3-Router-Worker"),
  );
  assert.isFalse(codexKeysDifferOnlyInMarks(delegate, delegate));
});
