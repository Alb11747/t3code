import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as Clock from "effect/Clock";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as TestClock from "effect/testing/TestClock";

import { makeReadings, Readings, sharedUsageProbe } from "./antigravityReadings.fork.ts";

const email = "Person@example.test";
const digest = "143b53b0840f6e1fcf8537a38513b59a9f326c72f577f17d1da67393eff1d413";
const at = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
const reset = "2026-12-27T03:19:47.123Z";

const setup = Effect.fn("setup")(function* (
  ages: Record<string, number | "missing" | "old" | "slow" | "404" | "other">,
  known = true,
) {
  const now = yield* Clock.currentTimeMillis;
  const posts: string[] = [];
  const stopped: string[] = [];
  let probes = 0;
  let gets = 0;
  const client = HttpClient.make((request) =>
    Effect.gen(function* () {
      const host = new URL(request.url).hostname;
      const age = ages[host];
      if (request.method === "POST") {
        posts.push(
          request.body._tag === "Uint8Array" ? new TextDecoder().decode(request.body.body) : "",
        );
        if (host === "pending")
          return yield* Effect.never.pipe(
            Effect.ensuring(
              Effect.sync(() => {
                stopped.push(host);
              }),
            ),
          );
        return HttpClientResponse.fromWeb(request, new Response(null, { status: 503 }));
      }
      gets++;
      if (age === "slow") return yield* Effect.never;
      if (age === "404")
        return HttpClientResponse.fromWeb(request, new Response(null, { status: 404 }));
      return HttpClientResponse.fromWeb(
        request,
        Response.json({
          version: 1,
          accounts: [
            {
              id: "sample",
              label: "Quota",
              providerInstanceId: "antigravity",
              account_digest: age === "old" ? undefined : age === "other" ? "other" : digest,
              taken_at:
                age === "missing" ? undefined : at(now - (typeof age === "number" ? age : 1)),
              windows:
                age === "missing"
                  ? []
                  : [{ id: "claude_gpt-7d", kind: "weekly", label: "Weekly", usedPercent: 40 }],
            },
          ],
        }),
      );
    }),
  );
  const readings = makeReadings(
    yield* Digest.Digest.pipe(Effect.provide(NodeCrypto.layer)),
    client,
    Effect.succeed(Object.keys(ages).map((id) => UsageLimitSourceId.make(id))),
    (id) => Effect.succeed({ url: "https://" + id, managementKey: "test" }),
  );
  const local = {
    checkedAt: at(now),
    cliEmail: email,
    windows: [
      {
        id: "3p-weekly",
        kind: "weekly",
        label: "Claude and GPT weekly",
        usedPercent: 35,
        resetsAt: reset,
      },
    ],
  } as const;
  const probe = yield* sharedUsageProbe({
    accountEmail: Effect.succeed(known ? email : undefined),
    probe: Effect.sync(() => {
      probes++;
      return local;
    }),
  }).pipe(Effect.provideService(Readings, readings));
  return { probe, local, now, posts, stopped, counts: () => [gets, probes] };
});

it.effect("uses only the newest matching reading and never echoes it", () =>
  Effect.gen(function* () {
    const h = yield* setup({ a: 90000, b: 40000, c: "other" });
    const result = yield* h.probe(undefined, false);
    expect(result.checkedAt).toBe(at(h.now - 40000));
    expect(result.windows[0]?.id).toBe("3p-weekly");
    expect(h.counts()).toEqual([3, 0]);
    expect(h.posts).toEqual([]);
  }),
);

it.effect("probes on stale or empty readings and sends once per matching hub without waiting", () =>
  Effect.gen(function* () {
    const h = yield* setup({ pending: "missing", failed: 300001, other: "other", legacy: "old" });
    expect(yield* h.probe(undefined, false)).toEqual(h.local);
    yield* TestClock.adjust(3100);
    expect(h.stopped).toEqual(["pending"]);
    expect(h.posts).toHaveLength(2);
    for (const body of h.posts)
      expect(JSON.parse(body)).toEqual({
        account_digest: digest,
        provider: "antigravity",
        sender: expect.stringMatching(/^t3:[a-z0-9][a-z0-9_.-]{0,63}$/),
        taken_at: h.local.checkedAt,
        windows: [
          {
            bucket: "claude_gpt",
            window: "7d",
            used_percent: 35,
            resets_at: "2026-12-27T03:19:47Z",
          },
        ],
      });
  }),
);

it.effect("a fresh request or a newer displayed reading rules out reuse", () =>
  Effect.gen(function* () {
    const h = yield* setup({ a: 31000 });
    expect(yield* h.probe(undefined, true)).toEqual(h.local);
    expect(yield* h.probe(at(h.now - 1000), false)).toEqual(h.local);
    yield* TestClock.adjust(3100);
    expect(h.posts).toHaveLength(2);
  }),
);

it.effect("missing routes and slow lookups fall back silently, unknown sign-ins skip hubs", () =>
  Effect.gen(function* () {
    const h = yield* setup({ a: "404", b: "slow" });
    const fiber = yield* Effect.forkChild(h.probe(undefined, false));
    yield* TestClock.adjust(5000);
    expect(yield* Fiber.join(fiber)).toEqual(h.local);
    expect(h.posts).toEqual([]);
    const unknown = yield* setup({ a: 1 }, false);
    expect(yield* unknown.probe(undefined, false)).toEqual(unknown.local);
    expect(unknown.counts()).toEqual([0, 1]);
  }),
);
