import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { UsageLimitSourceId } from "@t3tools/contracts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";
import { usageSourceRefreshDelay } from "./usageSourceRetry.fork.ts";

it("backs off from 30 seconds to 4 minutes, then returns to the idle interval", () => {
  const idle = 15 * 60_000;
  expect(
    [0, 1, 2, 3, 4, 5, 6, 7, 40].map((failed) => usageSourceRefreshDelay(failed, idle)),
  ).toEqual([idle, 30_000, 60_000, 120_000, 240_000, 240_000, 240_000, idle, idle]);
});

it.effect("re-reads a hub that failed sooner than the idle interval, then returns to it", () => {
  let accountReads = 0;
  // 2026-12-11 19:10-19:26Z: an ~8-minute router blip stayed "unavailable" until the next
  // 15-minute idle read, refusing account-named launches meanwhile.
  let hubUp = false;
  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.streamChanges.pipe(
      Stream.filter((next) => next.length > 0),
      Stream.runHead,
    );
    const error = Effect.map(sources.current, (current) => current[0]?.error);
    expect(accountReads).toBe(1);
    expect(yield* error).toBeDefined();
    // Retries at 30 s, then 60 s after that, with the hub still down.
    yield* TestClock.adjust("29 seconds");
    expect(accountReads).toBe(1);
    yield* TestClock.adjust("1 second");
    expect(accountReads).toBe(2);
    yield* TestClock.adjust("59 seconds");
    expect(accountReads).toBe(2);
    yield* TestClock.adjust("1 second");
    expect(accountReads).toBe(3);
    // The hub recovers; the next retry, 120 s later, clears the error.
    hubUp = true;
    yield* TestClock.adjust("119 seconds");
    expect(accountReads).toBe(3);
    yield* TestClock.adjust("1 second");
    expect(accountReads).toBe(4);
    expect(yield* error).toBeUndefined();
    // A good read resets the backoff to the 15-minute idle interval.
    yield* TestClock.adjust("14 minutes");
    expect(accountReads).toBe(4);
    yield* TestClock.adjust("1 minute");
    expect(accountReads).toBe(5);
  }).pipe(
    Effect.provide([
      ServerSettings.layerTest({
        backgroundActivity: {
          profile: "custom",
          overrides: { providerHealthRefreshInterval: Duration.hours(6) },
        },
        usageLimitSources: {
          [UsageLimitSourceId.make("hub")]: {
            kind: "cliproxy",
            url: "https://hub.test",
            managementKey: "key",
            enabled: true,
          },
        },
      }),
      Layer.mock(BackgroundPolicy.BackgroundPolicy)({
        shouldRunScopeWork: () => Effect.succeed(false),
      }),
      Layer.succeed(SecretResolver.SecretResolver, {
        label: (provider) => Effect.succeed(provider),
        read: (references) => Effect.succeed(references.map(() => undefined)),
        invalidate: () => Effect.void,
      }),
      Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.sync(() => {
            if (new URL(request.url).pathname.endsWith("/auth-files")) {
              accountReads += 1;
              if (hubUp) {
                return HttpClientResponse.fromWeb(
                  request,
                  Response.json({
                    files: [{ id: "a.json", auth_index: "a", provider: "codex" }],
                  }),
                );
              }
            }
            return HttpClientResponse.fromWeb(request, new Response("down", { status: 503 }));
          }),
        ),
      ),
      NodeCrypto.layer,
    ]),
    Effect.scoped,
  );
});
