import * as PlatformCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import { HttpClient, HttpClientResponse } from "effect/http";

import { makeCliproxyApi } from "./cliproxyApi.ts";

const hub = { url: "http://hub.test:8317", managementKey: "management-secret" };
const session = "6f1c2a9e-0000-4000-8000-000000000001";

function routerHub(answer: (request: { method: string; path: string; body: unknown }) => unknown) {
  const requests: Array<{ method: string; path: string; body: unknown }> = [];
  const http = HttpClient.make((request) =>
    Effect.sync(() => {
      const body =
        request.body._tag === "Uint8Array"
          ? JSON.parse(new TextDecoder().decode(request.body.body))
          : undefined;
      const url = new URL(request.url);
      const seen = { method: request.method, path: url.pathname + url.search, body };
      requests.push(seen);
      const answered = answer(seen);
      return HttpClientResponse.fromWeb(
        request,
        answered instanceof Response ? answered : Response.json(answered),
      );
    }),
  );
  return {
    requests,
    api: makeCliproxyApi.pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(PlatformCrypto.layer),
    ),
  };
}

const pinInput = {
  sessions: [session],
  account: "account-0123456789abcdef",
  stall: false,
  expiresAt: "2026-11-20T00:00:00.000Z",
};

describe("quota-router account controls", () => {
  it.effect.each([
    { name: "moves an owned conversation when the router confirms the move pin", renew: false },
    { name: "leaves an explicit override returned by a renewal intact", renew: true },
  ])("$name", ({ renew }) =>
    Effect.gen(function* () {
      const test = routerHub(() =>
        renew
          ? { pin_renewal: true, pins: [{ session, account: pinInput.account, stall: true }] }
          : { pins: [{ session, account: pinInput.account, move: true }] },
      );
      yield* (yield* test.api).pin(hub, { ...pinInput, move: true, renew });
      expect(test.requests).toEqual([
        {
          method: "POST",
          path: "/v0/management/control/pin",
          body: {
            sessions: [session],
            account: "account-0123456789abcdef",
            stall: false,
            expires_at: "2026-11-20T00:00:00.000Z",
            move: true,
            ...(renew ? { renew: true } : {}),
          },
        },
      ]);
    }),
  );

  it.effect("withdraws a move pin that an older router stored as a plain pin", () =>
    Effect.gen(function* () {
      const test = routerHub(({ method }) =>
        method === "POST"
          ? { pins: [{ session, account: "account-0123456789abcdef", stall: false }] }
          : { pins: [] },
      );
      const result = yield* (yield* test.api)
        .pin(hub, { ...pinInput, move: true })
        .pipe(Effect.result);
      expect(Result.isFailure(result) && result.failure.detail).toMatch(/Update it to 0\.24\.0/);
      expect(test.requests.map(({ method, body }) => [method, body])).toEqual([
        ["POST", expect.objectContaining({ move: true })],
        ["DELETE", { sessions: [session] }],
      ]);
    }),
  );

  it.effect("withdraws a move pin the router saved before failing to save the move", () =>
    Effect.gen(function* () {
      const test = routerHub(({ method }) =>
        method === "POST" ? new Response("", { status: 503 }) : { pins: [] },
      );
      const result = yield* (yield* test.api)
        .pin(hub, { ...pinInput, move: true })
        .pipe(Effect.result);
      expect(Result.isFailure(result)).toBe(true);
      expect(test.requests.map(({ method, body }) => [method, body])).toEqual([
        ["POST", expect.objectContaining({ move: true })],
        ["DELETE", { sessions: [session] }],
      ]);
    }),
  );

  it.effect("reads the owner, request kind and current account from the pick preview", () =>
    Effect.gen(function* () {
      const test = routerHub(() => ({
        account: "account-0123456789abcdef",
        owner: "account-fedcba9876543210",
        reset_at: null,
        basis: "steered",
        kind: "compaction",
        current: "account-fedcba9876543210",
        switch_below_context_tokens: 100000,
      }));
      const pick = yield* (yield* test.api).nextPick(hub, {
        provider: "claude",
        session,
        kind: "compaction",
        keepWarm: true,
      });
      expect(pick).toEqual({
        account: "account-0123456789abcdef",
        owner: "account-fedcba9876543210",
        resetsAt: null,
        basis: "steered",
        kind: "compaction",
        current: "account-fedcba9876543210",
        switchBelowContextTokens: 100000,
      });
      expect(test.requests[0]?.path).toContain("kind=compaction&keep_warm=1");
    }),
  );

  it.effect("previews an agent-started run's pick as worker work", () =>
    Effect.gen(function* () {
      const test = routerHub(() => ({ account: "account-0123456789abcdef" }));
      const api = yield* test.api;
      yield* api.nextPick(hub, { provider: "codex", session, worker: true });
      yield* api.nextPick(hub, { provider: "codex", session });
      expect(test.requests[0]?.path).toContain("worker=1");
      expect(test.requests[1]?.path).not.toContain("worker");
    }),
  );

  it.effect("sends margin overrides and subscription ends in the router's shapes", () =>
    Effect.gen(function* () {
      const test = routerHub(() => ({ pins: [] }));
      const api = yield* test.api;
      const margin = {
        sessions: [session],
        expiresAt: "2026-11-14T13:00:00.000Z",
        actor: "T3 Code",
      };
      yield* api.margin(hub, { ...margin, headroomScale: 0 });
      yield* api.margin(hub, { ...margin, headroomScale: null });
      yield* api.subscriptionEnd(hub, "account-0123456789abcdef", "2026-12-01T00:00:00.000Z");
      yield* api.subscriptionEnd(hub, "account-0123456789abcdef", null);
      expect(test.requests.map(({ method, path, body }) => [method, path, body])).toEqual([
        [
          "POST",
          "/v0/management/control/margin",
          {
            sessions: [session],
            headroom_scale: 0,
            expires_at: "2026-11-14T13:00:00.000Z",
            actor: "T3 Code",
          },
        ],
        ["DELETE", "/v0/management/control/margin", { sessions: [session], actor: "T3 Code" }],
        [
          "PUT",
          "/v0/management/control/end",
          { account: "account-0123456789abcdef", ends_at: "2026-12-01T00:00:00.000Z" },
        ],
        ["DELETE", "/v0/management/control/end", { account: "account-0123456789abcdef" }],
      ]);
    }),
  );

  it.effect.each([
    {
      // HMAC-SHA256("management-secret", '["claude","7"]'), as AgentBridge derives it.
      name: "computes legacy aliases for a router that publishes none",
      listing: undefined,
      aliases: ["account-de21b724378312e0", "account-69e27c40424fa28a"],
    },
    {
      name: "takes published aliases and computes none for an unlisted account",
      listing: [
        {
          account: "account-aaaaaaaaaaaaaaaa",
          provider: "claude",
          auth_index: "7",
          legacy_account: "account-de21b724378312e0",
        },
        // Another provider's slot with the same index is a different account.
        { account: "account-bbbbbbbbbbbbbbbb", provider: "codex", auth_index: "8" },
      ],
      aliases: ["account-aaaaaaaaaaaaaaaa", undefined],
    },
    {
      name: "leaves aliases unknown until the router has listed its accounts",
      listing: null,
      aliases: [undefined, undefined],
    },
  ])("$name", ({ listing, aliases }) =>
    Effect.gen(function* () {
      const test = routerHub(({ path }) =>
        path.endsWith("/auth-files")
          ? {
              files: [
                { id: "a.json", auth_index: "7", provider: "claude", email: "a@x.test" },
                { id: "b.json", auth_index: "8", provider: "claude", email: "b@x.test" },
              ],
            }
          : { status_code: 500, body: "" },
      );
      const { accounts } = yield* (yield* test.api).readAccounts(hub, Effect.succeed(listing));
      expect(accounts.map((account) => account.routerAlias)).toEqual(aliases);
    }),
  );

  it.effect("reads a session's silent account switches and skips unreadable entries", () =>
    Effect.gen(function* () {
      const test = routerHub(() => ({
        switches: [
          {
            id: "sw-1",
            session: "sanitized",
            provider: "claude",
            from_account: "account-0123456789abcdef",
            to_account: "account-fedcba9876543210",
            reason: "usage_limit",
            at: "2026-12-03T01:20:00Z",
          },
          {
            id: "sw-2",
            from_account: "account-0123456789abcdef",
            to_account: "account-fedcba9876543210",
            reason: "usage_limit",
            at: "not a time",
          },
        ],
      }));
      const switches = yield* (yield* test.api).accountSwitches(hub, {
        provider: "claude",
        session,
      });
      expect(switches).toEqual([
        {
          id: "sw-1",
          from: "account-0123456789abcdef",
          to: "account-fedcba9876543210",
          reason: "usage_limit",
          at: "2026-12-03T01:20:00.000Z",
        },
      ]);
      expect(test.requests[0]?.path).toBe(
        `/v0/management/control/subscription-outcomes?provider=claude&session=${session}`,
      );
    }),
  );

  it.effect("reads no switches from a hub without the endpoint", () =>
    Effect.gen(function* () {
      const test = routerHub(() => new Response("", { status: 404 }));
      expect(
        yield* (yield* test.api).accountSwitches(hub, { provider: "codex", session }),
      ).toBeNull();
    }),
  );
});

describe("quota-router account choices", () => {
  const override = {
    thread_id: "thread-1",
    session_id: session,
    account: "account-0123456789abcdef",
    wait: true,
    version: 1_765_400_000_000,
    expires_at: "2026-12-18T00:00:00.000Z",
  };

  it.effect("reads the capability and overrides from control", () =>
    Effect.gen(function* () {
      const test = routerHub(() => ({
        account_choice: { move: true },
        overrides: [override],
      }));
      const control = yield* (yield* test.api).control(hub);
      expect(control.account_choice).toEqual({ move: true });
      expect(control.overrides).toEqual([override]);
      // An older router lists neither.
      const old = routerHub(() => ({ pins: [] }));
      expect((yield* (yield* old.api).control(hub)).account_choice).toBeUndefined();
    }),
  );

  it.effect("writes an override and reads a stored or ignored answer", () =>
    Effect.gen(function* () {
      let answer: unknown = { ...override, current: "account-fedcba9876543210" };
      const test = routerHub(() => answer);
      const api = yield* test.api;
      const input = {
        threadId: "thread-1",
        session,
        account: "account-0123456789abcdef",
        wait: false,
        waitAfter: Date.parse("2026-12-11T05:00:00.000Z"),
        version: 1_765_400_000_000,
        move: true,
      };
      expect(yield* api.accountChoice(hub, input)).toMatchObject({
        thread_id: "thread-1",
        current: "account-fedcba9876543210",
      });
      expect(test.requests[0]).toEqual({
        method: "PUT",
        path: "/v0/management/control/account-choice",
        body: {
          thread_id: "thread-1",
          session_id: session,
          account: "account-0123456789abcdef",
          wait: false,
          wait_after: "2026-12-11T05:00:00.000Z",
          version: 1_765_400_000_000,
          move: true,
        },
      });
      answer = { ignored: "older", version: 1_765_500_000_000 };
      expect(yield* api.accountChoice(hub, { ...input, account: null, move: false })).toEqual({
        ignored: "older",
        version: 1_765_500_000_000,
      });
      // Automatic carries no move.
      expect(test.requests[1]?.body).not.toHaveProperty("move");
    }),
  );
});
