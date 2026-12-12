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
    Effect.provide(
      hubLayers(["hub"], () => {
        accountReads += 1;
        return hubUp;
      }),
    ),
    Effect.scoped,
  );
});

it.effect("a hub that never reads does not slow the retries of another hub", () => {
  const reads = { broken: 0, good: 0 };
  let goodUp = true;
  return Effect.gen(function* () {
    const sources = yield* UsageLimitSources.make;
    yield* sources.streamChanges.pipe(
      Stream.filter((next) => next.length > 0),
      Stream.runHead,
    );
    // The broken hub spends its fast retries (30 s, 1, 2, 4, 4 and 4 minutes), then waits the
    // 15-minute idle interval.
    // The clock moves in steps so each read schedules the next from its own time.
    const advance = (seconds: number) =>
      Effect.repeat(TestClock.adjust("30 seconds"), { times: seconds / 30 - 1 });
    yield* advance(930);
    expect(reads).toEqual({ broken: 7, good: 7 });
    goodUp = false;
    yield* advance(900);
    expect(reads).toEqual({ broken: 8, good: 8 });
    // The good hub's first failure retries 30 s later, though the broken hub still fails.
    yield* TestClock.adjust("29 seconds");
    expect(reads.good).toBe(8);
    yield* TestClock.adjust("1 second");
    expect(reads.good).toBe(9);
  }).pipe(
    Effect.provide(
      hubLayers(["broken", "good"], (hub) => {
        reads[hub as keyof typeof reads] += 1;
        return hub === "good" && goodUp;
      }),
    ),
    Effect.scoped,
  );
});

/** Enabled CLIProxy hubs at https://<id>.test; `read` counts an account read and says if it works. */
const hubLayers = (ids: ReadonlyArray<string>, read: (id: string) => boolean) =>
  Layer.mergeAll(
    ServerSettings.layerTest({
      backgroundActivity: {
        profile: "custom",
        overrides: { providerHealthRefreshInterval: Duration.hours(6) },
      },
      usageLimitSources: Object.fromEntries(
        ids.map((id) => [
          UsageLimitSourceId.make(id),
          {
            kind: "cliproxy" as const,
            url: `https://${id}.test`,
            managementKey: "key",
            enabled: true,
          },
        ]),
      ),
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
          const url = new URL(request.url);
          if (url.pathname.endsWith("/auth-files") && read(url.hostname.replace(/\.test$/, ""))) {
            return HttpClientResponse.fromWeb(
              request,
              Response.json({ files: [{ id: "a.json", auth_index: "a", provider: "codex" }] }),
            );
          }
          return HttpClientResponse.fromWeb(request, new Response("down", { status: 503 }));
        }),
      ),
    ),
    NodeCrypto.layer,
  );
