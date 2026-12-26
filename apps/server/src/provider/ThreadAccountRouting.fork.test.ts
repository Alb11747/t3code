import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import {
  sameThreadAccountChoice,
  type ThreadAccountChoice,
  type ThreadAccountLateMove,
} from "@t3tools/contracts/threadAccount.fork";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ServerProvider } from "@t3tools/contracts/server";
import { UsageLimitSourceError } from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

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
  readonly refreshFailed?: boolean;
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
          firstRefreshDone: input.unprimed ? Effect.never : Effect.void,
          current: Effect.succeed(
            input.unprimed || input.refreshFailed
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
          movesOnce: () => Effect.succeed(false),
          routerAlias: () => Effect.succeed((alias) => alias),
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
      name: "refuses a waiting turn when the first refresh finished without snapshots",
      input: { accountChoice: CHOICE, refreshFailed: true },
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

  /**
   * A router with one-time moves and the thread's stored choice, both of which outlive T3's
   * process. `restart` drops only what T3 keeps in memory.
   */
  const oneTimeMoves = (input: {
    readonly choice: object;
    readonly movesOnce?: boolean;
    readonly pins?: ReadonlyArray<object>;
    readonly pin?: Effect.Effect<undefined, UsageLimitSourceError>;
    /** The router keeps the pin even when `pin` fails. */
    readonly lands?: boolean;
    /** The accounts T3 last read from the hub. */
    readonly accounts?: ReadonlyArray<object>;
    /** The plan ends the router declares now. */
    readonly ends?: ReadonlyArray<object>;
    readonly renamed?: Readonly<Record<string, string>>;
  }) => {
    const threadId = ThreadId.make("thread-1");
    const choice = { sourceId: "hub", account: CHOICE.account, stall: false, ...input.choice };
    const world = {
      stored: choice as ThreadAccountChoice | null,
      listed: (input.pins ?? []) as ReadonlyArray<object> | undefined,
      sent: [] as Pin[],
      unpinned: [] as Array<string>,
      late: null as ThreadAccountLateMove | null,
      unpinFails: false,
      readMeanwhile: Effect.void as Effect.Effect<unknown>,
      onControl: () => {},
      pin: input.pin ?? (Effect.undefined as Effect.Effect<undefined, UsageLimitSourceError>),
    };
    const start = Effect.gen(function* () {
      const routing = yield* ThreadAccountRouting.make;
      yield* routing.saveChoicesWith((_threadId, replaces, next, late) =>
        Effect.sync(() => {
          if (!sameThreadAccountChoice(world.stored, replaces)) return false;
          world.stored = next;
          if (late !== undefined) world.late = late;
          return true;
        }),
      );
      world.readMeanwhile = Effect.suspend(() =>
        routing.settleMove({ id: threadId, accountChoice: world.stored }),
      );
      return routing;
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.mock(ProviderRegistry.ProviderRegistry)({
            getProviders: Effect.succeed([
              {
                instanceId: "claude",
                driver: "claudeAgent",
                auth: { type: "customEndpoint", endpoint: HUB_ORIGIN },
              } as unknown as ServerProvider,
            ]),
          }),
          Layer.mock(UsageLimitSources.UsageLimitSources)({
            firstRefreshDone: Effect.void,
            current: Effect.succeed([
              {
                id: "hub",
                kind: "cliproxy",
                origin: HUB_ORIGIN,
                accounts: input.accounts ?? [],
              } as never,
            ]),
            hub: () => Effect.succeed({ url: HUB_ORIGIN, managementKey: "key" }),
            routerAlias: () => Effect.succeed((alias) => input.renamed?.[alias] ?? alias),
            movesOnce: () => Effect.succeed(input.movesOnce !== false),
            control: () =>
              Effect.suspend(() => {
                world.onControl();
                return world.listed === undefined
                  ? Effect.fail(new UsageLimitSourceError({ detail: "503" }))
                  : Effect.succeed({ pins: world.listed, ends: input.ends } as never);
              }),
            pin: (_hub, pin) =>
              Effect.gen(function* () {
                world.sent.push(pin);
                // A menu read while the call runs must not take the move for used up.
                yield* world.readMeanwhile;
                const keep = Effect.sync(() => {
                  world.listed = [
                    { session: pin.sessions[0], account: pin.account, move: pin.move },
                  ];
                });
                if (input.lands) yield* keep;
                yield* world.pin;
                yield* keep;
                return undefined;
              }),
            unpin: (_hub, sessions) =>
              Effect.suspend(() => {
                if (world.unpinFails)
                  return Effect.fail(new UsageLimitSourceError({ detail: "503" }));
                world.unpinned.push(...sessions);
                world.listed = [];
                return Effect.void;
              }),
          }),
        ),
      ),
    );
    const turn = Effect.fnUntraced(function* (
      routing: Effect.Success<typeof start>,
      run: number,
      session = "native",
      stallOnly?: true,
    ) {
      const fiber = yield* routing
        .prepareTurn({
          appThread: {
            id: threadId,
            accountChoice: world.stored,
            accountLateMove: world.late,
          } as never,
          providerThread: {
            id: PROVIDER_THREAD,
            driver: "claudeAgent",
            providerInstanceId: "claude",
            nativeThreadRef: { nativeId: session },
            lastRunOrdinal: run,
          } as never,
          ...(stallOnly ? { stallOnly } : {}),
          loadCompactions: Effect.succeed([]),
        })
        .pipe(Effect.forkChild);
      yield* TestClock.adjust("3 seconds");
      yield* Fiber.join(fiber);
    });
    return { world, start, turn, threadId };
  };

  it.effect("does not move a warm thread when the first pin listing failed", () =>
    Effect.gen(function* () {
      const { world, start, turn } = oneTimeMoves({ choice: {} });
      const routing = yield* start;
      world.listed = undefined;
      yield* turn(routing, 1);
      world.listed = [];
      yield* turn(routing, 2);
      expect(world.sent).toEqual([]);
      expect(world.stored).toBeNull();
    }),
  );

  it.effect("sends a one-time move once, across a restart, then returns to Automatic", () =>
    Effect.gen(function* () {
      const { world, start, turn, threadId } = oneTimeMoves({ choice: {} });
      yield* turn(yield* start, 1);
      expect(world.sent).toMatchObject([{ sessions: ["native"], stall: false, move: true }]);
      expect(world.sent[0]).toMatchObject({ once: true });
      expect(world.sent[0]).not.toHaveProperty("renew");

      const restarted = yield* start;
      // Only a title or a compaction ran: the router still lists the move.
      yield* turn(restarted, 2);
      expect(world.stored?.movePin?.session).toBe("native");
      // A router that does not answer proves nothing.
      world.listed = undefined;
      expect(yield* restarted.settleMove({ id: threadId, accountChoice: world.stored })).toBe(
        false,
      );
      world.listed = [];
      yield* turn(restarted, 3);
      expect(world.stored).toBeNull();
      yield* turn(restarted, 4);
      expect(world.sent).toHaveLength(1);
    }),
  );

  const sentMark = {
    threadId: "thread-1",
    session: "native",
    sentAt: "2026-12-28T12:00:00.000Z",
  };
  it.effect.each([
    {
      name: "sends an owed move on a later turn",
      choice: { movePin: { threadId: "thread-1", sentAt: "2026-12-28T12:00:00.000Z" } },
      run: 5,
      sent: 1,
      stored: "marked" as const,
    },
    {
      name: "repeats a refused move only before the turn starts",
      choice: {},
      pin: Effect.fail(new UsageLimitSourceError({ detail: "503" })),
      sent: 3,
      stored: "cleared" as const,
    },
    {
      name: "is back on Automatic at once when the call gets no answer in time",
      choice: {},
      pin: Effect.never,
      sent: 1,
      stored: "cleared" as const,
    },
    {
      name: "leaves an old thread where it is and drops its plain pin",
      choice: {},
      run: 5,
      pins: [{ session: "claude:native", account: CHOICE.account }],
      sent: 0,
      unpinned: ["native"],
      stored: "cleared" as const,
    },
    {
      name: "moves on a later turn when no earlier turn reached the router",
      choice: {},
      run: 5,
      sent: 1,
      stored: "marked" as const,
    },
    {
      name: "never sends a move again whose answers were lost",
      choice: {},
      pin: Effect.fail(new UsageLimitSourceError({ detail: "reset" })),
      lands: true,
      sent: 3,
      stored: "cleared" as const,
    },
    {
      name: "removes a wait that ended while the router was away",
      choice: { movePin: sentMark },
      pins: [{ session: "native", account: CHOICE.account, stall: true }],
      sent: 0,
      unpinned: ["native"],
      stored: "cleared" as const,
    },
    {
      name: "a copied choice moves neither thread",
      choice: { movePin: { ...sentMark, threadId: "thread-source" } },
      pins: [{ session: "native", account: CHOICE.account, move: true }],
      sent: 0,
      stored: "cleared" as const,
    },
    {
      name: "a new conversation drops the old one's unused move",
      choice: { movePin: { ...sentMark, session: "before-clear" } },
      pins: [{ session: "before-clear", account: CHOICE.account, move: true }],
      sent: 0,
      unpinned: ["before-clear"],
      stored: "cleared" as const,
    },
    {
      name: "keeps the renewed plain pin on a router without one-time moves",
      choice: {},
      movesOnce: false,
      run: 5,
      sent: 1,
      stored: "unmarked" as const,
    },
  ])("$name", (entry) =>
    Effect.gen(function* () {
      const { world, start, turn } = oneTimeMoves(entry);
      yield* turn(yield* start, entry.run ?? 1);
      expect(world.sent).toHaveLength(entry.sent);
      if (entry.movesOnce === false)
        expect(world.sent[0]).toMatchObject({ renew: true, move: false });
      expect(world.unpinned).toEqual(entry.unpinned ?? []);
      expect(
        world.stored === null
          ? "cleared"
          : world.stored.movePin === undefined
            ? "unmarked"
            : world.stored.movePin.session === undefined
              ? "owed"
              : "marked",
      ).toBe(entry.stored);
      if (entry.stored !== "marked" && entry.pin === undefined) return;
      // The turn's request used the move, confirmed or not: no later turn sends it again.
      world.listed = [];
      world.pin = Effect.undefined;
      const restarted = yield* start;
      yield* turn(restarted, 6);
      yield* turn(restarted, 7);
      expect(world.sent).toHaveLength(entry.sent);
      expect(world.stored).toBeNull();
    }),
  );

  // The router lead's test, December 23, 2026: a write that took 5 seconds arrived after message 1
  // had run on its usual account, and message 2 then moved the warm thread.
  it.effect("removes a move that arrives after its turn went on, and no other pin", () =>
    Effect.gen(function* () {
      const { world, start, turn } = oneTimeMoves({ choice: {}, pin: Effect.never });
      yield* turn(yield* start, 1);
      const pin = {
        session: "native",
        account: CHOICE.account,
        move: true,
        expires_at: world.sent[0]!.expiresAt,
      };
      const restarted = yield* start;
      // Somebody else's move to the same account.
      world.listed = [{ ...pin, expires_at: "2026-11-20T00:00:00.000Z" }];
      yield* turn(restarted, 2);
      expect(world.unpinned).toEqual([]);
      // Routers write the same time in their own format.
      world.listed = [{ ...pin, expires_at: pin.expires_at.replace("Z", "+00:00") }];
      // A pin that could not be removed is looked for again.
      world.unpinFails = true;
      yield* turn(restarted, 3);
      expect(world.late).not.toBeNull();
      world.unpinFails = false;
      yield* turn(restarted, 4);
      expect(world.unpinned).toEqual(["native"]);
      expect(world.late).toBeNull();
      expect(world.sent).toHaveLength(1);
    }),
  );

  it.effect("uses an unconfirmed move from the menu that arrived before the next turn", () =>
    Effect.gen(function* () {
      const expiresAt = "2027-01-04T11:00:00.000Z";
      const { world, start, turn } = oneTimeMoves({
        choice: { movePin: sentMark },
        pins: [{ session: "native", account: CHOICE.account, move: true, expires_at: expiresAt }],
      });
      world.late = {
        ...sentMark,
        sourceId: CHOICE.sourceId,
        account: CHOICE.account,
        expiresAt,
      } as never;
      yield* turn(yield* start, 1);
      expect(world.unpinned).toEqual([]);
      expect(world.stored?.movePin).toEqual(sentMark);
    }),
  );

  it.effect("pins a newer waiting choice again after a late move replaced its pin", () =>
    Effect.gen(function* () {
      const { world, start, turn } = oneTimeMoves({ choice: {}, pin: Effect.never });
      const routing = yield* start;
      yield* turn(routing, 1);
      world.pin = Effect.undefined;
      world.stored = { ...CHOICE, instanceId: "claude" } as never;
      yield* turn(routing, 2);
      world.listed = [
        {
          session: "native",
          account: CHOICE.account,
          move: true,
          expires_at: world.sent[0]!.expiresAt,
        },
      ];
      yield* turn(routing, 3);
      expect(world.unpinned).toEqual(["native"]);
      expect(world.sent.map(({ stall }) => stall)).toEqual([false, true, true]);
    }),
  );

  // Issue 315: the router refuses a waiting pin on an account whose declared plan end has passed.
  const NOW = "2026-12-25T12:00:00.000Z";
  const PAST = "2026-12-25T11:00:00.000Z";
  const FUTURE = "2026-12-26T11:00:00.000Z";
  const CURRENT_ALIAS = "account-aaaaaaaaaaaaaaaa";
  const waitingOn = (listedEnd: string | undefined, routerEnd: string | undefined) =>
    oneTimeMoves({
      choice: { stall: true, instanceId: "claude" },
      // The stored choice still has the account's older alias.
      renamed: { [CHOICE.account]: CURRENT_ALIAS },
      accounts: [
        {
          driver: "claudeAgent",
          routerAlias: CURRENT_ALIAS,
          ...(listedEnd === undefined ? {} : { subscriptionEndsAt: listedEnd }),
        },
        { driver: "claudeAgent", routerAlias: SPARE, subscriptionEndsAt: PAST },
      ],
      ends: [
        { account: SPARE, ends_at: PAST },
        ...(routerEnd === undefined ? [] : [{ account: CURRENT_ALIAS, ends_at: routerEnd }]),
      ],
      pins: [{ session: "claude:native", account: CURRENT_ALIAS, stall: true }],
    });

  it.effect.each([
    { name: "at the turn's start", session: "native", stallOnly: undefined, unpinned: ["native"] },
    // The pin is on the lost session.
    {
      name: "for a recovered conversation",
      session: "new",
      stallOnly: true as const,
      unpinned: [],
    },
  ])("returns a wait on an ended plan to Automatic $name", ({ session, stallOnly, unpinned }) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const { world, start, turn, threadId } = waitingOn(PAST, PAST);
      const routing = yield* start;
      yield* turn(routing, 1, session, stallOnly);
      expect(world.stored).toBeNull();
      expect(world.unpinned).toEqual(unpinned);
      yield* turn(routing, 2, session);
      expect(world.sent).toEqual([]);
      expect(yield* routing.pinFailed(threadId)).toBe(false);
    }),
  );

  it.effect.each([
    { name: "ends later", listed: FUTURE, router: FUTURE },
    { name: "has no known end", listed: undefined, router: undefined },
    { name: "was renewed since T3 read the account list", listed: PAST, router: undefined },
  ])("keeps waiting for an account that $name", ({ listed, router }) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const { world, start, turn } = waitingOn(listed, router);
      yield* turn(yield* start, 1);
      expect(world.stored).toMatchObject({ account: CHOICE.account, stall: true });
      expect(world.sent).toMatchObject([{ account: CURRENT_ALIAS, stall: true }]);
      expect(world.unpinned).toEqual([]);
    }),
  );

  it.effect("keeps the choice of an ended plan until the router removed its pin", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const { world, start, turn, threadId } = waitingOn(PAST, PAST);
      world.unpinFails = true;
      world.pin = Effect.fail(new UsageLimitSourceError({ detail: "503" }));
      const routing = yield* start;
      expect(yield* turn(routing, 1).pipe(Effect.flip)).toMatchObject({
        _tag: "RouterStallPinError",
      });
      expect(world.stored).not.toBeNull();
      expect(yield* routing.pinFailed(threadId)).toBe(true);
      world.unpinFails = false;
      yield* turn(routing, 2);
      expect(world.stored).toBeNull();
      expect(world.unpinned).toEqual(["native"]);
      expect(yield* routing.pinFailed(threadId)).toBe(false);
    }),
  );

  it.effect("leaves a newer choice and its pin alone when the old one's plan has ended", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(NOW));
      const { world, start, turn } = waitingOn(PAST, PAST);
      const newer = { ...CHOICE, account: "account-cccccccccccccccc" } as never;
      world.onControl = () => {
        world.stored = newer;
        world.listed = [{ session: "native", account: "account-cccccccccccccccc", stall: true }];
      };
      yield* turn(yield* start, 1);
      expect(world.stored).toBe(newer);
      expect(world.unpinned).toEqual([]);
      expect(world.sent).toEqual([]);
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
