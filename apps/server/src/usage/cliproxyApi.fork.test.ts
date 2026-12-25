import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import { makeCliproxyApi, modelAliasMap } from "./cliproxyApi.ts";
const config = {
  kind: "cliproxy",
  url: "http://hub.test:8317",
  managementKey: "management-secret",
  enabled: true,
} as const;

describe("quota-router next-pick preview", () => {
  const hubAnswering = (answer: (url: URL) => Response) =>
    makeCliproxyApi.pipe(
      Effect.provideService(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.succeed(HttpClientResponse.fromWeb(request, answer(new URL(request.url)))),
        ),
      ),
      Effect.provide(NodeCrypto.layer),
    );

  it.effect("requires both fresh windows on the protected router decision", () =>
    Effect.gen(function* () {
      const requests: string[] = [];
      const observation = "1969-12-31T23:59:59Z";
      let windows: unknown = { "5h": observation, "7d": observation };
      const quota = {
        protected: true,
        state: "available",
        account: "selected",
        hold_for_expectation: false,
        revision: "1",
      };
      let blocked = false;
      const api = yield* hubAnswering((url) => {
        requests.push(url.pathname.split("/").at(-1) ?? "");
        return Response.json({
          blocked,
          account: null,
          codex_quota: { ...quota, fresh_windows: windows },
        });
      });
      const request = {
        provider: "codex",
        session: "session",
        model: "model",
        recoverAfter: -2000,
        codexAdmission: {
          planOnly: true,
          allowCredits: false,
          defaultProtection: true,
          retry: false,
        },
      } as const;
      expect((yield* api.nextPick(config, request))?.recovered).toBe("selected");
      expect(requests).toEqual(["next"]);
      for (const incomplete of [undefined, { "7d": observation }, { "5h": observation }]) {
        windows = incomplete;
        expect((yield* api.nextPick(config, request))?.recovered).toBeUndefined();
      }
      windows = { "5h": observation, "7d": observation };
      expect(
        (yield* api.nextPick(config, { ...request, account: "other" }))?.recovered,
      ).toBeUndefined();
      blocked = true;
      expect((yield* api.nextPick(config, request))?.recovered).toBeUndefined();
      blocked = false;
      quota.protected = false;
      expect((yield* api.nextPick(config, request))?.recovered).toBeUndefined();
    }),
  );

  it.effect("observes opaque policy changes and requires a positive matching Claude pick", () =>
    Effect.gen(function* () {
      const generation = "x&=+/";
      const seen: URL[] = [];
      let status = 200;
      let answer: Record<string, unknown> = {
        provider: "claude",
        kind: "next",
        policy_generation: generation,
        admissible: true,
        delegate_recovery: true,
        recovery_status: "available",
        blocked: false,
        account: "a",
      };
      const api = yield* hubAnswering((url) => {
        seen.push(url);
        return Response.json(answer, { status });
      });
      expect(yield* api.policyGeneration(config)).toBe(generation);
      expect(seen[0]?.search).toBe("");
      expect(yield* api.policyGeneration(config, generation)).toBe(generation);
      expect(seen[1]?.searchParams.get("since")).toBe(generation);
      expect(seen[1]?.searchParams.get("wait_ms")).toBe("15000");
      const request = {
        model: "opus",
        session: "root:child",
        pin: "a",
        delegate: true,
        worker: true,
        keepWarm: true,
        generation,
      };
      expect(yield* api.previewClaudeWake(config, request)).toBe(true);
      expect(Object.fromEntries(seen[2]!.searchParams)).toMatchObject({
        session: "root:child",
        model: "opus",
        delegate: "1",
        worker: "1",
        kind: "next",
        keep_warm: "1",
        account: "a",
      });
      status = 201;
      expect(yield* api.previewClaudeWake(config, request)).toBeNull();
      status = 200;
      yield* api.previewClaudeWake(config, {
        ...request,
        worker: false,
        keepWarm: false,
        delegate: false,
      });
      for (const flag of ["worker", "keep_warm", "delegate"])
        expect(seen.at(-1)?.searchParams.has(flag)).toBe(false);
      const valid = answer;
      answer = { ...valid, window: "5h", reset_at: "2026-12-19T18:00:00Z" };
      expect(yield* api.previewClaudeWake(config, request)).toBe(true);
      for (const invalid of [
        { account: "b" },
        { blocked: true },
        { admissible: false },
        { admissible: undefined },
        { delegate_recovery: false },
        { recovery_status: "retry" },
        { blocked: undefined },
        { retry_at: "later" },
        { retry_window: "5h" },
        { retry_account: "a" },
        { blocked_reason: "quota" },
        { preference_evidence: "insufficient" },
        { reset_at: "later" },
        { policy_generation: "other" },
        { kind: "compaction" },
      ]) {
        answer = { ...valid, ...invalid };
        expect(yield* api.previewClaudeWake(config, request)).not.toBe(true);
      }
      answer = {};
      expect(yield* api.policyGeneration(config)).toBeNull();
    }),
  );

  it.effect("asks for the session's pick and returns that account's reset", () =>
    Effect.gen(function* () {
      const seen: URL[] = [];
      const api = yield* hubAnswering((url) => {
        seen.push(url);
        return Response.json({
          account: "account-0123456789abcdef",
          basis: "pinned",
          reset_at: "2026-11-12T17:30:00.123456789+01:00",
        });
      });
      const pick = yield* api.nextPickReset(config, {
        provider: "claude",
        session: "abc def",
        model: "claude-opus-5-5",
      });
      expect(pick).toEqual({
        resetsAt: "2026-11-12T16:30:00.123Z",
        lastAccount: "account-0123456789abcdef",
      });
      expect(seen[0]?.pathname).toMatch(/\/v0\/management\/control\/next$/);
      expect(Object.fromEntries(seen[0]!.searchParams)).toEqual({
        provider: "claude",
        session: "abc def",
        model: "claude-opus-5-5",
      });
    }),
  );

  it.effect.each([true, false])(
    "sends a versioned Codex funding preview (plan-only %s)",
    (planOnly) =>
      Effect.gen(function* () {
        const seen: URL[] = [];
        const api = yield* hubAnswering((url) => {
          seen.push(url);
          return Response.json({
            codex_admission: {
              version: 1,
              state: "limited",
              generation: "opaque",
              revision: "west-1",
              expires_at: "2099-01-01T00:00:00Z",
            },
          });
        });
        const pick = yield* api.nextPick(config, {
          provider: "codex",
          account: "pinned",
          model: "gpt-5",
          session: "bound",
          codexAdmission: {
            planOnly,
            allowCredits: !planOnly,
            defaultProtection: true,
            retry: true,
          },
        });
        expect(pick?.codexAdmission).toEqual({
          version: 1,
          state: "limited",
          generation: "opaque",
          revision: "west-1",
          expires_at: "2099-01-01T00:00:00Z",
        });
        expect(Object.fromEntries(seen[0]!.searchParams)).toEqual({
          provider: "codex",
          account: "pinned",
          model: "gpt-5",
          session: "bound",
          admission_version: "1",
          plan_only: planOnly ? "1" : "0",
          allow_credits: planOnly ? "0" : "1",
          default_protection: "1",
          retry: "1",
        });
      }),
  );

  it.effect.each([
    { version: 2, state: "limited", generation: "opaque" },
    { version: 1, state: "new-state", generation: "opaque" },
  ])("ignores unsupported admission answers: %j", (codex_admission) =>
    Effect.gen(function* () {
      const api = yield* hubAnswering(() => Response.json({ account: "picked", codex_admission }));
      const result = yield* api.nextPick(config, { provider: "codex" });
      expect(result?.account).toBe("picked");
      expect(result?.codexAdmission).toBeUndefined();
    }),
  );

  it.effect("keeps the account preview when a router sends an unfamiliar Codex quota shape", () =>
    Effect.gen(function* () {
      const api = yield* hubAnswering(() =>
        Response.json({
          account: "fixture-account",
          basis: "pinned",
          codex_quota: { state: "new-state", version: 2 },
        }),
      );
      expect(yield* api.nextPick(config, { provider: "codex" })).toMatchObject({
        account: "fixture-account",
        basis: "pinned",
      });
    }),
  );

  it.effect("falls back when the router cannot determine an account", () =>
    Effect.gen(function* () {
      const api = yield* hubAnswering(() =>
        Response.json({ provider: "codex", account: null, basis: "earliest", reset_at: null }),
      );
      expect(yield* api.nextPickReset(config, { provider: "codex" })).toBeNull();
    }),
  );

  it.effect("reports that a stock hub without the route cannot preview picks", () =>
    Effect.gen(function* () {
      const api = yield* hubAnswering(() => new Response("404 page not found", { status: 404 }));
      expect(yield* api.nextPickReset(config, { provider: "codex" })).toBeNull();
    }),
  );
});
describe("quota-router pins", () => {
  const waiting = { session: "native", account: "account-b", stall: true };
  it.effect.each([
    { name: "a refused one-time move", once: true, status: 503, kept: [waiting] },
    { name: "a one-time move the reply does not show", once: true, status: 200, kept: [waiting] },
    // Without one-time moves nothing looks for a late pin, so the failure withdraws it.
    { name: "a refused move", once: false, status: 503, kept: [] },
  ])("$name leaves $kept.length of another tool's pins", ({ once, status, kept }) =>
    Effect.gen(function* () {
      let pins: ReadonlyArray<object> = [waiting];
      const api = yield* makeCliproxyApi.pipe(
        Effect.provideService(
          HttpClient.HttpClient,
          HttpClient.make((request) =>
            Effect.sync(() => {
              if (request.method === "DELETE") pins = [];
              return HttpClientResponse.fromWeb(
                request,
                Response.json({ pins }, { status: request.method === "DELETE" ? 200 : status }),
              );
            }),
          ),
        ),
        Effect.provide(NodeCrypto.layer),
      );
      const result = yield* api
        .pin(config, {
          sessions: ["native"],
          account: "account-a",
          stall: false,
          expiresAt: "2026-12-30T00:00:00.000Z",
          move: true,
          ...(once ? { once } : {}),
        })
        .pipe(Effect.result);
      expect(result._tag).toBe("Failure");
      expect(pins).toEqual(kept);
    }),
  );
});

describe("hub model aliases", () => {
  it("maps each channel's retired IDs to the model that answers them", () => {
    expect(
      modelAliasMap({
        "oauth-model-alias": {
          Claude: [
            { name: "claude-opus-5-5", alias: "claude-opus-4-7" },
            // The proxy keeps the first target for an ID and skips self-aliases.
            { name: "claude-sonnet-5-5", alias: "claude-opus-4-7" },
            { name: "claude-fable-5-2", alias: "claude-fable-5-2" },
          ],
          codex: [{ name: "gpt-6.1-sol", alias: "gpt-6-sol" }],
          gemini: null,
        },
      }),
    ).toEqual({
      claude: { "claude-opus-4-7": "claude-opus-5-5" },
      codex: { "gpt-6-sol": "gpt-6.1-sol" },
    });
    expect(modelAliasMap({ "oauth-model-alias": null })).toEqual({});
  });
});
