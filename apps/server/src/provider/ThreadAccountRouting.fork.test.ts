import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
  type OrchestrationV2TurnItem,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RouterAccountAlias,
  type ServerProvider,
  ThreadAccountError,
  ThreadId,
  UsageLimitSourceError,
  UsageLimitSourceId,
} from "@t3tools/contracts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as ServerSettings from "../serverSettings.ts";
import type { RouterListing } from "../usage/cliproxyApi.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";
import * as ThreadAccountRouting from "./ThreadAccountRouting.fork.ts";

const PROVIDER_THREAD = ProviderThreadId.make("provider-thread-claude");
const OTHER_PROVIDER_THREAD = ProviderThreadId.make("provider-thread-other");
const MOVED_AT = "2026-11-14T11:00:00.000Z";
const compaction = (
  completedAt: string,
  status = "completed",
  providerThreadId = PROVIDER_THREAD,
) =>
  ({
    type: "compaction",
    status,
    providerThreadId,
    completedAt: DateTime.makeUnsafe(completedAt),
  }) as unknown as OrchestrationV2TurnItem;

describe("accountMoveDropsThinking", () => {
  it.each([
    { movedAt: null, items: [], drops: false },
    { movedAt: "2026-11-14T12:00:00.000Z", items: [], drops: true },
    {
      movedAt: "2026-11-14T12:00:00.000Z",
      items: [compaction("2026-11-14T11:00:00.000Z")],
      drops: true,
    },
    {
      movedAt: "2026-11-14T12:00:00.000Z",
      items: [compaction("2026-11-14T13:00:00.000Z", "failed")],
      drops: true,
    },
    {
      movedAt: "2026-11-14T12:00:00.000Z",
      items: [compaction("2026-11-14T13:00:00.000Z")],
      drops: false,
    },
    {
      movedAt: "2026-11-14T12:00:00.000Z",
      items: [compaction("2026-11-14T13:00:00.000Z", "completed", ProviderThreadId.make("codex"))],
      drops: true,
    },
  ])("moved $movedAt with $items.length compactions drops: $drops", ({ movedAt, items, drops }) => {
    expect(ThreadAccountRouting.accountMoveDropsThinking(movedAt, items, PROVIDER_THREAD)).toBe(
      drops,
    );
  });
});

type Pin = Parameters<UsageLimitSources.UsageLimitSources["Service"]["pin"]>[1];
const HUB_ORIGIN = "http://hub.test";
const CHOICE = { sourceId: "hub", account: "account-0123456789abcdef", stall: true };

function prepareTurn(input: {
  readonly accountChoice?: object;
  readonly accountMovedAtByProviderThread?: Readonly<
    Record<string, Readonly<Record<string, string>>>
  >;
  readonly nativeThreadId?: string | null;
  readonly missingHubConfig?: boolean;
  readonly unprimed?: boolean;
  readonly instanceId?: string;
  readonly driver?: "claudeAgent" | "codex";
  readonly endpoint?: string;
  readonly listUnavailable?: boolean;
  readonly pin?: Effect.Effect<undefined, UsageLimitSourceError>;
  /** More turns on the same thread, each after advancing the clock this far. */
  readonly laterTurns?: ReadonlyArray<Duration.Input>;
  readonly forgetBeforeLaterTurns?: boolean;
}) {
  const pins: Pin[] = [];
  const driver = input.driver ?? "claudeAgent";
  const instanceId = input.instanceId ?? "claude";
  return Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-11-14T12:00:00.000Z"));
    const routing = yield* ThreadAccountRouting.make;
    const turn = routing.prepareTurn({
      appThread: {
        id: "thread-1",
        accountChoice: input.accountChoice,
        accountMovedAtByProviderThread: input.accountMovedAtByProviderThread,
      } as never,
      providerThread: {
        id: PROVIDER_THREAD,
        driver,
        providerInstanceId: instanceId,
        nativeThreadRef:
          input.nativeThreadId === null ? null : { nativeId: input.nativeThreadId ?? "native" },
      } as never,
      loadCompactions: Effect.succeed([]),
    });
    const fiber = yield* turn.pipe(Effect.result, Effect.forkChild);
    // The turn-start pin gives up after three seconds.
    yield* TestClock.adjust("3 seconds");
    const result = yield* Fiber.join(fiber);
    if (input.forgetBeforeLaterTurns) yield* routing.forgetPin("thread-1" as never);
    for (const delay of input.laterTurns ?? []) {
      yield* TestClock.adjust(delay);
      yield* turn;
    }
    return {
      result,
      pins,
      pinFailed: yield* routing.pinFailed("thread-1" as never),
    };
  }).pipe(
    Effect.scoped,
    Effect.provide(
      Layer.mergeAll(
        ServerSettings.ServerSettingsService.layerTest({}),
        Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed([
            {
              instanceId,
              driver,
              auth: { type: "customEndpoint", endpoint: input.endpoint ?? HUB_ORIGIN },
            } as ServerProvider,
          ]),
        }),
        Layer.mock(UsageLimitSources.UsageLimitSources)({
          routerChoices: () => Effect.undefined,
          firstRefreshDone: input.unprimed ? Effect.never : Effect.void,
          current: Effect.succeed(
            input.unprimed
              ? []
              : [
                  {
                    id: UsageLimitSourceId.make(CHOICE.sourceId),
                    kind: "cliproxy",
                    origin: HUB_ORIGIN,
                    accounts: input.listUnavailable ? [] : [{ driver }],
                    ...(input.listUnavailable ? { error: "Could not list hub accounts." } : {}),
                  } as never,
                ],
          ),
          hub: () =>
            Effect.succeed(
              input.missingHubConfig ? null : { url: HUB_ORIGIN, managementKey: "key" },
            ),
          routerAlias: () => Effect.succeed((alias) => alias),
          // A router before account choices answers control without the capability.
          control: () => Effect.succeed({}),
          pin: (_hub, pin) =>
            Effect.sync(() => void pins.push(pin)).pipe(
              Effect.andThen(input.pin ?? Effect.undefined),
            ),
        }),
      ),
    ),
  );
}

describe("latestTokenUsage", () => {
  it("reads past a later turn that reported no usage, such as a stopped held request", () => {
    const warm = {
      updatedAt: "2026-12-03T10:00:00.000Z",
      promptCacheExpiresAt: "2026-12-03T11:00:00.000Z",
    };
    const turns = [
      {
        providerThreadId: "conversation",
        tokenUsage: { ...warm, updatedAt: "2026-12-03T09:00:00.000Z" },
      },
      { providerThreadId: "conversation", tokenUsage: warm },
      { providerThreadId: "other", tokenUsage: { ...warm, updatedAt: "2026-12-03T10:30:00.000Z" } },
      // Created when the held request was sent; the router never answered it.
      { providerThreadId: "conversation" },
    ];
    expect(ThreadAccountRouting.latestTokenUsage(turns, "conversation")).toBe(warm);
    expect(ThreadAccountRouting.latestTokenUsage(turns, "missing")).toBeUndefined();
  });
});

describe("ThreadAccountRouting.prepareTurn", () => {
  it.effect.each([
    {
      name: "pins the thread's chosen account for a week",
      input: { accountChoice: CHOICE },
      pins: [
        {
          sessions: ["native"],
          account: CHOICE.account,
          stall: true,
          expiresAt: "2026-11-21T11:00:00.000Z",
          renew: true,
          move: false,
          threadId: "thread-1",
        },
      ],
      drops: false,
    },
    // Each pin restarts the router's hold and labels it cold (Dec 9 audit: ~35 re-pins in an hour).
    {
      name: "sends no pin on a later turn on the same account",
      input: { accountChoice: CHOICE, laterTurns: [Duration.minutes(1), Duration.days(2)] },
      pins: [expect.objectContaining({ account: CHOICE.account })],
      drops: false,
    },
    {
      name: "renews an unchanged pin within a day of its expiry",
      input: { accountChoice: CHOICE, laterTurns: [Duration.minutes(1), Duration.days(6)] },
      pins: [
        expect.objectContaining({ expiresAt: "2026-11-21T11:00:00.000Z" }),
        expect.objectContaining({ expiresAt: "2026-11-27T11:01:03.000Z" }),
      ],
      drops: false,
    },
    {
      name: "pins again once the account choice changed elsewhere",
      input: {
        accountChoice: CHOICE,
        forgetBeforeLaterTurns: true,
        laterTurns: [Duration.minutes(1)],
      },
      pins: [
        expect.objectContaining({ account: CHOICE.account }),
        expect.objectContaining({ account: CHOICE.account }),
      ],
      drops: false,
    },
    {
      name: "pins again once a stopped wait's reset passes",
      input: {
        accountChoice: { ...CHOICE, stall: false, stallResumesAt: "2026-11-14T13:00:00.000Z" },
        laterTurns: [Duration.minutes(1), Duration.hours(2), Duration.minutes(1)],
      },
      pins: [expect.objectContaining({ stall: false }), expect.objectContaining({ stall: true })],
      drops: false,
    },
    {
      name: "retries a pin that failed",
      input: {
        accountChoice: { ...CHOICE, stall: false },
        pin: Effect.fail(new UsageLimitSourceError({ detail: "503" })),
        laterTurns: [Duration.minutes(1)],
      },
      pins: [
        expect.objectContaining({ account: CHOICE.account }),
        expect.objectContaining({ account: CHOICE.account }),
      ],
      drops: false,
    },
    {
      name: "keeps the move on the re-pin while moved thinking is still dropped",
      input: {
        accountChoice: { ...CHOICE, instanceId: "claude" },
        accountMovedAtByProviderThread: { [PROVIDER_THREAD]: { native: MOVED_AT } },
      },
      pins: [expect.objectContaining({ account: CHOICE.account, move: true })],
      drops: true,
    },
    { name: "makes no router call without a choice", input: {}, pins: [], drops: false },
    // Stop waiting on a held thread lasts one reset (user, 2026-11-28).
    {
      name: "falls back until a stopped wait's reset",
      input: {
        accountChoice: { ...CHOICE, stall: false, stallResumesAt: "2026-11-14T15:00:00.000Z" },
      },
      pins: [expect.objectContaining({ account: CHOICE.account, stall: false })],
      drops: false,
    },
    {
      name: "waits again once a stopped wait's reset has passed",
      input: {
        accountChoice: { ...CHOICE, stall: false, stallResumesAt: "2026-11-14T11:00:00.000Z" },
      },
      pins: [expect.objectContaining({ account: CHOICE.account, stall: true })],
      drops: false,
    },
    {
      name: "refreshes a legacy Codex wait as a fallback pin",
      input: {
        accountChoice: { ...CHOICE, instanceId: "codex" },
        instanceId: "codex",
        driver: "codex" as const,
      },
      pins: [expect.objectContaining({ account: CHOICE.account, stall: false })],
      drops: false,
    },
    {
      name: "renews an existing pin while the matched hub's account list is unavailable",
      input: { accountChoice: CHOICE, listUnavailable: true },
      pins: [expect.objectContaining({ account: CHOICE.account, stall: true })],
      drops: false,
    },
    {
      name: "does not renew a saved pin after the provider endpoint changes",
      input: { accountChoice: CHOICE, endpoint: "http://other.test" },
      pins: [],
      drops: false,
    },
    {
      name: "ignores a move on a different conversation",
      input: {
        accountChoice: { ...CHOICE, instanceId: "claude-work" },
        accountMovedAtByProviderThread: { [OTHER_PROVIDER_THREAD]: { native: MOVED_AT } },
      },
      pins: [],
      drops: false,
    },
    {
      name: "keeps dropping moved thinking after going back to automatic routing",
      input: { accountMovedAtByProviderThread: { [PROVIDER_THREAD]: { native: MOVED_AT } } },
      pins: [],
      drops: true,
    },
    {
      name: "carries recovery when a compatible instance resumes the moved conversation",
      input: {
        accountChoice: { ...CHOICE, instanceId: "claude" },
        instanceId: "claude-work",
        accountMovedAtByProviderThread: { [PROVIDER_THREAD]: { native: MOVED_AT } },
      },
      pins: [],
      drops: true,
    },
    {
      name: "leaves a replacement native session alone even when it uses the same provider row",
      input: {
        accountChoice: CHOICE,
        nativeThreadId: "replacement",
        accountMovedAtByProviderThread: { [PROVIDER_THREAD]: { native: MOVED_AT } },
      },
      pins: [expect.objectContaining({ sessions: ["replacement"], move: false })],
      drops: false,
    },
    {
      name: "leaves another conversation's thinking intact even when it has its own pin",
      input: {
        accountChoice: { ...CHOICE, instanceId: "claude" },
        accountMovedAtByProviderThread: { [OTHER_PROVIDER_THREAD]: { native: MOVED_AT } },
      },
      pins: [expect.objectContaining({ account: CHOICE.account, move: false })],
      drops: false,
    },
    {
      name: "refuses to start when a waiting pin fails",
      input: {
        accountChoice: CHOICE,
        listUnavailable: true,
        pin: Effect.fail(new UsageLimitSourceError({ detail: "503" })),
      },
      pins: [expect.objectContaining({ account: CHOICE.account })],
      pinFailed: true,
    },
    {
      name: "does not mark a choice that falls back anyway",
      input: {
        accountChoice: { ...CHOICE, stall: false },
        pin: Effect.fail(new UsageLimitSourceError({ detail: "503" })),
      },
      pins: [expect.objectContaining({ account: CHOICE.account })],
      drops: false,
    },
    {
      name: "refuses to start when the waiting pin times out",
      input: {
        accountChoice: CHOICE,
        accountMovedAtByProviderThread: { [PROVIDER_THREAD]: { native: MOVED_AT } },
        pin: Effect.never,
      },
      pins: [expect.objectContaining({ account: CHOICE.account })],
      pinFailed: true,
    },
    {
      name: "fails closed before the first hub refresh if it does not finish",
      input: { accountChoice: CHOICE, unprimed: true },
      pins: [],
      pinFailed: true,
    },
    {
      name: "refuses to start when the matched hub has no control config",
      input: { accountChoice: CHOICE, missingHubConfig: true },
      pins: [],
      pinFailed: true,
    },
    {
      name: "refuses to start a waiting turn without a native session to pin",
      input: { accountChoice: CHOICE, nativeThreadId: null },
      pins: [],
      pinFailed: true,
    },
  ])("$name", ({ input, pins, drops, pinFailed }) =>
    Effect.gen(function* () {
      const result = yield* prepareTurn(input);
      expect(result.pins).toEqual(pins);
      expect(result.result).toMatchObject(
        pinFailed
          ? { _tag: "Failure", failure: { _tag: "RouterStallPinError", threadId: "thread-1" } }
          : { _tag: "Success", success: drops },
      );
      expect(result.pinFailed).toBe(pinFailed === true);
    }),
  );

  it.effect("retries an unpin owed from going back to Automatic until control answers", () => {
    const unpins: Array<ReadonlyArray<string>> = [];
    let controlDown = true;
    return Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      const threadId = ThreadId.make("thread-1");
      yield* routing.oweUnpin(threadId, [
        { sourceId: UsageLimitSourceId.make(CHOICE.sourceId), sessions: ["native", "older"] },
      ]);
      const turn = routing.prepareTurn({
        appThread: { id: threadId, accountChoice: null } as never,
        providerThread: {
          id: PROVIDER_THREAD,
          driver: "claudeAgent",
          providerInstanceId: "claude",
          nativeThreadRef: { nativeId: "native" },
        } as never,
        loadCompactions: Effect.succeed([]),
      });
      // A hub that still fails costs the turn nothing but a warning.
      expect(yield* turn).toBe(false);
      controlDown = false;
      yield* turn;
      yield* turn;
      expect(unpins).toEqual([
        ["native", "older"],
        ["native", "older"],
      ]);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          ServerSettings.ServerSettingsService.layerTest({}),
          Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
          Layer.mock(UsageLimitSources.UsageLimitSources)({
            routerChoices: () => Effect.undefined,
            hub: () => Effect.succeed({ url: HUB_ORIGIN, managementKey: "key" }),
            unpin: (_hub, sessions) =>
              Effect.sync(() => void unpins.push(sessions)).pipe(
                Effect.andThen(
                  controlDown
                    ? Effect.fail(new UsageLimitSourceError({ detail: "401" }))
                    : Effect.void,
                ),
              ),
          }),
        ),
      ),
    );
  });
});

it.effect.each([
  { currentChoice: null, compatibleSwitch: false },
  { currentChoice: "claude-work", compatibleSwitch: false },
  { currentChoice: "claude-work", compatibleSwitch: true },
])(
  "loads the older move after a pin change ($currentChoice, compatible switch $compatibleSwitch)",
  ({ currentChoice, compatibleSwitch }) =>
    Effect.gen(function* () {
      const thread = {
        id: ThreadId.make("thread:legacy-move"),
        accountMovedAt: MOVED_AT,
        accountChoice: currentChoice === null ? null : { ...CHOICE, instanceId: currentChoice },
      };
      const instance = ProviderInstanceId.make("claude");
      const other = ProviderInstanceId.make("claude-work");
      const attempts = [
        {
          providerThreadId: PROVIDER_THREAD,
          providerInstanceId: instance,
          nativeThreadId: "native",
          startedAt: DateTime.makeUnsafe("2026-11-14T10:00:00.000Z"),
        },
        {
          providerThreadId: OTHER_PROVIDER_THREAD,
          providerInstanceId: other,
          nativeThreadId: "other",
          startedAt: DateTime.makeUnsafe(
            compatibleSwitch ? "2026-11-14T11:30:00.000Z" : "2026-11-14T10:30:00.000Z",
          ),
        },
      ];
      const read: Parameters<typeof ThreadAccountRouting.readLegacyAccountMove>[3] = ({
        commandId,
      }) => {
        expect(commandId).toBe(`thread-account:${thread.id}:${Date.parse(MOVED_AT)}`);
        return Stream.make({
          event: {
            type: "thread.metadata-updated",
            threadId: thread.id,
            payload: {
              accountMovedAt: MOVED_AT,
              activeProviderThreadId: PROVIDER_THREAD,
              accountChoice: { ...CHOICE, instanceId: compatibleSwitch ? other : instance },
            },
          },
        } as never);
      };
      const readMove = (id: ProviderThreadId, nativeId: string, reader = read) =>
        ThreadAccountRouting.readLegacyAccountMove(
          thread,
          { id, nativeThreadRef: { nativeId } as never },
          attempts,
          reader,
        );
      expect(yield* readMove(PROVIDER_THREAD, "native")).toBe(MOVED_AT);
      expect(yield* readMove(PROVIDER_THREAD, "replacement")).toBeUndefined();
      expect(yield* readMove(OTHER_PROVIDER_THREAD, "other")).toBeUndefined();
      expect(yield* readMove(PROVIDER_THREAD, "native", () => Stream.empty)).toBeUndefined();
    }),
);

// HMAC-SHA256("management-secret", '["claude","7"]'): the slot's alias before quota router 0.28.0.
const LEGACY = "account-de21b724378312e0";
const CURRENT = "account-aaaaaaaaaaaaaaaa";
const SPARE = "account-bbbbbbbbbbbbbbbb";
const HUB = UsageLimitSourceId.make("hub");

// A hub with two Claude slots whose router lists `router.listing` (omitted when undefined) and
// never answers `GET control` while `hangs`, completing `asked` instead.
function aliasHub(router: {
  listing: RouterListing;
  pins?: ReadonlyArray<unknown>;
  hangs?: boolean;
  asked?: Deferred.Deferred<void>;
}) {
  const pins: Array<unknown> = [];
  const http = HttpClient.make((request) =>
    router.hangs && new URL(request.url).pathname.endsWith("/control")
      ? (router.asked ? Deferred.succeed(router.asked, undefined) : Effect.void).pipe(
          Effect.andThen(Effect.never),
        )
      : Effect.sync(() => {
          const path = new URL(request.url).pathname;
          const body =
            request.body._tag === "Uint8Array"
              ? JSON.parse(new TextDecoder().decode(request.body.body))
              : undefined;
          if (path.endsWith("/control/pin")) pins.push(body.account);
          const answer = path.endsWith("/auth-files")
            ? {
                files: [
                  { id: "a.json", auth_index: "7", provider: "claude", email: "a@x.test" },
                  { id: "b.json", auth_index: "8", provider: "claude", email: "b@x.test" },
                ],
              }
            : path.endsWith("/control")
              ? {
                  pins: router.pins ?? [],
                  ...(router.listing === undefined ? {} : { accounts: router.listing }),
                }
              : path.endsWith("/api-call")
                ? { status_code: 500, body: "" }
                : { pins: [] };
          return HttpClientResponse.fromWeb(request, Response.json(answer));
        }),
  );
  const layer = Layer.mergeAll(
    ServerSettings.ServerSettingsService.layerTest({
      usageLimitSources: {
        [HUB]: {
          kind: "cliproxy",
          url: "http://hub.test",
          managementKey: "management-secret",
          enabled: true,
        },
      },
    }),
    Layer.succeed(SecretResolver.SecretResolver, {
      label: (provider) => Effect.succeed(provider),
      read: (references) => Effect.succeed(references.map(() => undefined)),
      invalidate: () => Effect.void,
    }),
    Layer.mock(BackgroundPolicy.BackgroundPolicy)({
      shouldRunScopeWork: () => Effect.succeed(false),
    }),
    Layer.succeed(HttpClient.HttpClient, http),
    Layer.mock(ProviderRegistry.ProviderRegistry)({
      getProviders: Effect.succeed([
        {
          instanceId: ProviderInstanceId.make("claude"),
          driver: "claudeAgent",
          auth: { type: "customEndpoint", endpoint: HUB_ORIGIN },
        } as ServerProvider,
      ]),
    }),
    NodeCrypto.layer,
  );
  return { pins, layer };
}

const aliasesOf = (sources: UsageLimitSources.UsageLimitSources["Service"]) =>
  sources.current.pipe(
    Effect.map((snapshots) => snapshots[0]?.accounts.map((account) => account.routerAlias)),
  );

describe("router account aliases", () => {
  it.effect(
    "re-pins a legacy choice by its new alias, and by its legacy one after a rollback",
    () => {
      const router: { listing: RouterListing; pins?: ReadonlyArray<unknown> } = {
        listing: [
          { account: CURRENT, provider: "claude", auth_index: "7", legacy_account: LEGACY },
          { account: SPARE, provider: "claude", auth_index: "8" },
        ],
      };
      const hub = aliasHub(router);
      return Effect.gen(function* () {
        const sources = yield* UsageLimitSources.make;
        const routing = yield* ThreadAccountRouting.make.pipe(
          Effect.provideService(UsageLimitSources.UsageLimitSources, sources),
        );
        const turn = (account: string) =>
          routing.prepareTurn({
            appThread: { id: "thread-1", accountChoice: { ...CHOICE, account } } as never,
            providerThread: {
              driver: "claudeAgent",
              providerInstanceId: "claude",
              nativeThreadRef: { nativeId: "native" },
            } as never,
            loadCompactions: Effect.succeed([]),
          });
        yield* sources.refresh;
        expect(yield* aliasesOf(sources)).toEqual([CURRENT, SPARE]);
        yield* turn(LEGACY);
        // A router rolled back to 0.27.0 resolves only legacy aliases.
        router.listing = undefined;
        yield* sources.refresh;
        expect(yield* aliasesOf(sources)).toEqual([LEGACY, "account-69e27c40424fa28a"]);
        // Also when it already lists the pin under the new alias it loaded.
        router.pins = [{ session: "claude:native", account: CURRENT }];
        yield* turn(CURRENT);
        expect(hub.pins).toEqual([CURRENT, LEGACY]);
      }).pipe(Effect.provide(hub.layer), Effect.scoped);
    },
  );

  it.effect("names a newly listed account once a control read sees it", () => {
    const router: { listing: RouterListing } = { listing: null };
    const hub = aliasHub(router);
    return Effect.gen(function* () {
      const sources = yield* UsageLimitSources.make;
      yield* sources.refresh;
      expect(yield* aliasesOf(sources)).toEqual([undefined, undefined]);
      router.listing = [{ account: CURRENT, provider: "claude", auth_index: "7" }];
      yield* sources.control(HUB, { url: "http://hub.test", managementKey: "management-secret" });
      const renamed = yield* sources.streamChanges.pipe(
        Stream.map((snapshots) => snapshots[0]?.accounts.map((account) => account.routerAlias)),
        Stream.filter((aliases) => aliases?.[0] === CURRENT),
        Stream.runHead,
      );
      expect(renamed._tag).toBe("Some");
    }).pipe(Effect.provide(hub.layer), Effect.scoped);
  });

  it.effect("keeps the last listing when the router stops answering within three seconds", () => {
    const router: { listing: RouterListing; hangs?: boolean; asked: Deferred.Deferred<void> } = {
      listing: [{ account: CURRENT, provider: "claude", auth_index: "7" }],
      asked: Deferred.makeUnsafe<void>(),
    };
    const hub = aliasHub(router);
    return Effect.gen(function* () {
      const sources = yield* UsageLimitSources.make;
      yield* sources.refresh;
      router.hangs = true;
      const refresh = yield* sources.refresh.pipe(Effect.forkChild);
      yield* Deferred.await(router.asked);
      // Startup refreshes can queue behind it, each waiting three seconds; the general management
      // timeout alone would take 15.
      yield* TestClock.adjust("14 seconds");
      yield* Fiber.join(refresh);
      expect(yield* aliasesOf(sources)).toEqual([CURRENT, undefined]);
    }).pipe(Effect.provide(hub.layer), Effect.scoped);
  });
});

describe("account-choice overrides", () => {
  type Override = Parameters<UsageLimitSources.UsageLimitSources["Service"]["accountChoice"]>[2];
  const CHOSEN = {
    sourceId: UsageLimitSourceId.make(CHOICE.sourceId),
    account: RouterAccountAlias.make(CHOICE.account),
    stall: true,
  };
  const THREAD = ThreadId.make("thread-1");
  const VERSION = "2026-11-14T11:30:00.000Z";
  const claudeThread = (nativeId: string | null = "native") =>
    ({
      id: PROVIDER_THREAD,
      driver: "claudeAgent",
      providerInstanceId: "claude",
      nativeThreadRef: nativeId === null ? null : { nativeId },
    }) as never;

  function overrideHub(router: {
    capability?: { move?: boolean; wait_after?: boolean } | null;
    answer?: (input: Override) => Effect.Effect<unknown, UsageLimitSourceError>;
    listed?: ReadonlyArray<{ thread_id: string; session_id: string; version: number }>;
    /** What `GET control` lists after a pin fails, for a router that just cut over. */
    controlCapability?: boolean;
  }) {
    const sent: Override[] = [];
    const pins: Pin[] = [];
    // Like UsageLimitSources, a control read refreshes the cached capability.
    let capability = router.capability;
    const layer = Layer.mergeAll(
      ServerSettings.ServerSettingsService.layerTest({}),
      Layer.mock(ProviderRegistry.ProviderRegistry)({
        getProviders: Effect.succeed([
          {
            instanceId: "claude",
            driver: "claudeAgent",
            auth: { type: "customEndpoint", endpoint: HUB_ORIGIN },
          } as ServerProvider,
        ]),
      }),
      Layer.mock(UsageLimitSources.UsageLimitSources)({
        firstRefreshDone: Effect.void,
        current: Effect.succeed([
          {
            id: UsageLimitSourceId.make(CHOICE.sourceId),
            kind: "cliproxy",
            origin: HUB_ORIGIN,
            accounts: [{ driver: "claudeAgent" }],
          } as never,
        ]),
        hub: () => Effect.succeed({ url: HUB_ORIGIN, managementKey: "key" }),
        routerAlias: () => Effect.succeed((alias) => alias),
        routerChoices: () =>
          Effect.succeed(
            capability === null
              ? { capability: null, overrides: [] }
              : {
                  capability: capability ?? { move: true },
                  overrides: (router.listed ?? []).map((entry) => ({
                    ...entry,
                    account: null,
                    wait: false,
                  })),
                },
          ),
        accountChoice: (_sourceId, _hub, input) =>
          Effect.sync(() => void sent.push(input)).pipe(
            Effect.andThen(
              router.answer?.(input) ??
                Effect.succeed({
                  thread_id: input.threadId,
                  session_id: input.session,
                  account: input.account,
                  wait: input.wait,
                  version: input.version,
                }),
            ),
            Effect.map((reply) => reply as never),
          ),
        control: () =>
          Effect.sync(() => {
            if (!router.controlCapability) return {};
            capability = { move: true };
            return { account_choice: capability };
          }),
        pin: (_hub, pin) =>
          Effect.sync(() => void pins.push(pin)).pipe(
            Effect.andThen(Effect.fail(new UsageLimitSourceError({ detail: "pins are gone" }))),
          ),
      }),
    );
    return { sent, pins, layer };
  }

  it.effect("headers carry the choice, its wait and version, and Automatic's version", () => {
    const hub = overrideHub({ capability: { move: true, wait_after: true } });
    return Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-14T12:00:00.000Z"));
      const routing = yield* ThreadAccountRouting.make;
      const of = (thread: object) =>
        routing.routerAccountFor({ id: THREAD, ...thread } as never, {
          providerInstanceId: ProviderInstanceId.make("claude"),
          driver: ProviderDriverKind.make("claudeAgent"),
        });
      expect(yield* of({ accountChoice: CHOSEN, accountChoiceAt: VERSION })).toEqual({
        threadId: THREAD,
        account: CHOICE.account,
        wait: true,
        version: Date.parse(VERSION),
      });
      // Stored before versions existed: version 0 with the account; Automatic sends none.
      expect(yield* of({ accountChoice: CHOSEN })).toMatchObject({ version: 0 });
      expect(yield* of({ accountChoice: null })).toEqual({ threadId: THREAD });
      expect(yield* of({ accountChoice: null, accountChoiceAt: VERSION })).toEqual({
        threadId: THREAD,
        version: Date.parse(VERSION),
      });
      const resumesAt = "2026-11-14T13:00:00.000Z";
      expect(
        yield* of({ accountChoice: { ...CHOSEN, stall: false, stallResumesAt: resumesAt } }),
      ).toMatchObject({ wait: false, waitAfter: Date.parse(resumesAt) });
      // Another provider instance is behind no hub: no headers at all.
      expect(
        yield* routing.routerAccountFor({ id: THREAD, accountChoice: CHOSEN } as never, {
          providerInstanceId: ProviderInstanceId.make("native"),
          driver: ProviderDriverKind.make("claudeAgent"),
        }),
      ).toBeUndefined();
    }).pipe(Effect.provide(hub.layer));
  });

  it.effect("sends a deliberate switch with move, an automatic choice without", () => {
    const hub = overrideHub({});
    return Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      const appThread = { id: THREAD, accountChoice: CHOSEN, accountChoiceAt: VERSION };
      expect(
        yield* routing.sendOverride({ appThread, providerThread: claudeThread(), move: true }),
      ).toEqual({ kind: "sent", moved: true });
      // A change to Automatic never moves, even when its caller says the switch was deliberate.
      yield* routing.sendOverride({
        appThread: { ...appThread, accountChoice: null },
        providerThread: claudeThread(),
        move: true,
      });
      yield* routing.sendOverride({ appThread, providerThread: claudeThread(), move: false });
      expect(hub.sent).toEqual([
        {
          threadId: THREAD,
          session: "native",
          account: CHOICE.account,
          wait: true,
          waitAfter: undefined,
          version: Date.parse(VERSION),
          move: true,
        },
        expect.objectContaining({ account: null, wait: false, move: false }),
        expect.objectContaining({ account: CHOICE.account, move: false }),
      ]);
      // Without a native session there is nothing to override; the process headers carry it.
      expect(
        yield* routing.sendOverride({ appThread, providerThread: claudeThread(null), move: true }),
      ).toEqual({ kind: "none" });
      expect(hub.sent).toHaveLength(3);
    }).pipe(Effect.provide(hub.layer));
  });

  it.effect.each([
    { name: "a router without move", capability: { wait_after: true }, current: undefined },
    { name: "a router still reporting the old account", capability: { move: true }, current: "x" },
  ])("keeps a switch pending with $name", ({ capability, current }) => {
    const hub = overrideHub({
      capability,
      answer: (input) =>
        Effect.succeed({
          thread_id: input.threadId,
          session_id: input.session,
          account: input.account,
          wait: input.wait,
          version: input.version,
          ...(current === undefined ? {} : { current: "account-fedcba9876543210" }),
        }),
    });
    return Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      expect(
        yield* routing.sendOverride({
          appThread: { id: THREAD, accountChoice: CHOSEN, accountChoiceAt: VERSION },
          providerThread: claudeThread(),
          move: true,
        }),
      ).toEqual({ kind: "sent", moved: false });
    }).pipe(Effect.provide(hub.layer));
  });

  it.effect("leaves a hub without the capability to pins", () => {
    const hub = overrideHub({ capability: null });
    return Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      expect(
        yield* routing.sendOverride({
          appThread: { id: THREAD, accountChoice: CHOSEN },
          providerThread: claudeThread(),
          move: true,
        }),
      ).toEqual({ kind: "legacy" });
      expect(hub.sent).toEqual([]);
    }).pipe(Effect.provide(hub.layer));
  });

  it.effect("owes a failed override, retries it at the next turn start and fails a wait", () => {
    let down = true;
    const hub = overrideHub({
      answer: (input) =>
        down
          ? Effect.fail(new UsageLimitSourceError({ detail: "unreachable" }))
          : Effect.succeed({
              thread_id: input.threadId,
              session_id: input.session,
              account: input.account,
              wait: input.wait,
              version: input.version,
            }),
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-14T12:00:00.000Z"));
      const routing = yield* ThreadAccountRouting.make;
      const appThread = { id: THREAD, accountChoice: CHOSEN, accountChoiceAt: VERSION };
      expect(
        yield* routing.sendOverride({ appThread, providerThread: claudeThread(), move: true }),
      ).toEqual({ kind: "owed" });
      const turn = routing.prepareTurn({
        appThread: appThread as never,
        providerThread: claudeThread(),
        loadCompactions: Effect.succeed([]),
      });
      // A waiting choice the router has not confirmed cannot start its turn.
      expect(yield* turn.pipe(Effect.result)).toMatchObject({
        _tag: "Failure",
        failure: { _tag: "RouterStallPinError" },
      });
      expect(yield* routing.pinFailed(THREAD)).toBe(true);
      down = false;
      expect(yield* turn).toBe(false);
      expect(yield* routing.pinFailed(THREAD)).toBe(false);
      // Paid: later turns send nothing, and the retry kept the deliberate switch's move.
      yield* turn;
      expect(hub.sent.map((entry) => entry.move)).toEqual([true, true, true]);
      expect(hub.pins).toEqual([]);
    }).pipe(Effect.provide(hub.layer));
  });

  it.effect("keeps a newer change's debt when an older write succeeds late", () => {
    let down = true;
    const hub = overrideHub({
      answer: (input) =>
        down
          ? Effect.fail(new UsageLimitSourceError({ detail: "unreachable" }))
          : Effect.succeed({
              thread_id: input.threadId,
              session_id: input.session,
              account: input.account,
              wait: input.wait,
              version: input.version,
            }),
    });
    return Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      const newer = {
        id: THREAD,
        accountChoice: CHOSEN,
        accountChoiceAt: "2026-11-14T11:31:00.000Z",
      };
      yield* routing.sendOverride({ appThread: newer, providerThread: claudeThread(), move: true });
      down = false;
      yield* routing.sendOverride({
        appThread: { id: THREAD, accountChoice: CHOSEN, accountChoiceAt: VERSION },
        providerThread: claudeThread(),
        move: false,
      });
      yield* routing.prepareTurn({
        appThread: newer as never,
        providerThread: claudeThread(),
        loadCompactions: Effect.succeed([]),
      });
      // The turn start still sent the newer version, with the deliberate switch's move.
      expect(hub.sent.at(-1)).toMatchObject({
        version: Date.parse("2026-11-14T11:31:00.000Z"),
        move: true,
      });
      expect(hub.sent).toHaveLength(3);
    }).pipe(Effect.provide(hub.layer));
  });

  it.effect("does not owe an override the router ignored as older, and reports it", () => {
    const hub = overrideHub({
      answer: () => Effect.succeed({ ignored: "older", version: Date.parse(VERSION) + 60_000 }),
    });
    return Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      const appThread = { id: THREAD, accountChoice: CHOSEN, accountChoiceAt: VERSION };
      expect(
        yield* routing.sendOverride({ appThread, providerThread: claudeThread(), move: false }),
      ).toEqual({ kind: "superseded", version: Date.parse(VERSION) + 60_000 });
      expect(yield* routing.supersededVersion(appThread, claudeThread())).toBe(
        Date.parse(VERSION) + 60_000,
      );
      yield* routing.prepareTurn({
        appThread: appThread as never,
        providerThread: claudeThread(),
        loadCompactions: Effect.succeed([]),
      });
      expect(hub.sent).toHaveLength(1);
    }).pipe(Effect.provide(hub.layer));
  });

  it.effect("reads another client's newer listed override as superseding", () => {
    const hub = overrideHub({
      listed: [{ thread_id: THREAD, session_id: "native", version: Date.parse(VERSION) + 1 }],
    });
    return Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      expect(
        yield* routing.supersededVersion({ id: THREAD, accountChoiceAt: VERSION }, claudeThread()),
      ).toBe(Date.parse(VERSION) + 1);
      expect(
        yield* routing.supersededVersion(
          { id: THREAD, accountChoiceAt: "2026-11-14T12:00:00.000Z" },
          claudeThread(),
        ),
      ).toBeUndefined();
    }).pipe(Effect.provide(hub.layer));
  });

  it.effect("takes the override path in the turn whose pin a cut-over router refused", () => {
    const hub = overrideHub({ capability: null, controlCapability: true });
    return Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-14T12:00:00.000Z"));
      const routing = yield* ThreadAccountRouting.make;
      // The cached state still says pins; the refused pin reads control again.
      const result = yield* routing
        .prepareTurn({
          appThread: { id: THREAD, accountChoice: CHOSEN, accountChoiceAt: VERSION } as never,
          providerThread: claudeThread(),
          loadCompactions: Effect.succeed([]),
        })
        .pipe(Effect.result);
      expect(hub.pins).toHaveLength(1);
      // A waiting choice starts its turn: the override carries it until the headers do.
      expect(result).toMatchObject({ _tag: "Success", success: false });
      expect(hub.sent).toEqual([expect.objectContaining({ account: CHOICE.account, move: false })]);
      expect(yield* routing.pinFailed(THREAD)).toBe(false);
    }).pipe(Effect.provide(hub.layer));
  });
});

describe("deferred account moves", () => {
  it.effect("drops thinking after a retried move that an earlier attempt already recorded", () =>
    Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      const threadId = ThreadId.make("thread-1");
      yield* routing.deferMove({
        threadId,
        providerThreadId: PROVIDER_THREAD,
        session: "native",
        compactionMessageId: ThreadAccountRouting.accountMoveCompactionMessageId(threadId, 1),
        dispatched: true,
        account: "spare@example.com",
        waitWhenOut: false,
        compaction: Effect.succeed("compacted"),
        // The choice was already saved with its move, so the retry finds nothing to change.
        apply: Effect.succeed(false),
      });
      expect(
        yield* routing.prepareTurn({
          appThread: {
            id: threadId,
            accountChoice: null,
            accountMovedAtByProviderThread: { [PROVIDER_THREAD]: { native: MOVED_AT } },
          } as never,
          providerThread: {
            id: PROVIDER_THREAD,
            driver: "claudeAgent",
            providerInstanceId: "claude",
            nativeThreadRef: { nativeId: "native" },
          } as never,
          loadCompactions: Effect.succeed([]),
        }),
      ).toBe(true);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          ServerSettings.ServerSettingsService.layerTest({}),
          Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
          Layer.mock(UsageLimitSources.UsageLimitSources)({
            routerChoices: () => Effect.undefined,
            current: Effect.succeed([]),
          }),
        ),
      ),
    ),
  );

  it.effect.each([
    { name: "retries a move whose hub failed until it goes through", retryable: true },
    { name: "drops a move that no longer applies", retryable: false },
  ])("$name", ({ retryable }) => {
    let attempts = 0;
    return Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      const threadId = ThreadId.make("thread-1");
      yield* routing.deferMove({
        threadId,
        providerThreadId: PROVIDER_THREAD,
        session: "native",
        compactionMessageId: ThreadAccountRouting.accountMoveCompactionMessageId(threadId, 1),
        dispatched: true,
        account: "spare@example.com",
        waitWhenOut: false,
        compaction: Effect.succeed("compacted"),
        apply: Effect.suspend(() =>
          ++attempts === 1
            ? Effect.fail(
                retryable
                  ? new ThreadAccountRouting.AccountMoveRetryable({})
                  : new ThreadAccountError({ detail: "That account is not on this hub." }),
              )
            : Effect.succeed(true),
        ),
      });
      const turn = routing.prepareTurn({
        appThread: { id: threadId, accountChoice: null } as never,
        providerThread: {
          id: PROVIDER_THREAD,
          driver: "claudeAgent",
          providerInstanceId: "claude",
          nativeThreadRef: { nativeId: "native" },
        } as never,
        loadCompactions: Effect.succeed([]),
      });
      expect(yield* turn).toBe(false);
      if (retryable) {
        expect(yield* routing.pendingMove(threadId)).toBeDefined();
        expect(yield* turn).toBe(true);
        expect(attempts).toBe(2);
      } else {
        expect(attempts).toBe(1);
      }
      expect(yield* routing.pendingMove(threadId)).toBeUndefined();
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          ServerSettings.ServerSettingsService.layerTest({}),
          Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
          Layer.mock(UsageLimitSources.UsageLimitSources)({
            routerChoices: () => Effect.undefined,
            current: Effect.succeed([]),
          }),
        ),
      ),
    );
  });
});
