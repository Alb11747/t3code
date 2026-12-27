import { describe, expect, it } from "@effect/vitest";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import { ProviderThreadId } from "@t3tools/contracts/baseSchemas";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  UsageLimitSourceError,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts/providerUsageLimits";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ClaudeKeepWarm from "../provider/ClaudeKeepWarm.fork.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ThreadAccountRouting from "../provider/ThreadAccountRouting.fork.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ThreadAccountService from "./ThreadAccountService.fork.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

const OWNER = "account-1111111111111111";
const OTHER = "account-2222222222222222";
const ELSEWHERE = "account-3333333333333333";
const CODEX_ACCOUNT = "account-4444444444444444";
// The aliases routers before 0.28.0 gave OWNER and OTHER.
const LEGACY_OWNER = "account-aaaaaaaaaaaaaaa1";
const LEGACY_OTHER = "account-aaaaaaaaaaaaaaa2";
const RENAMED = { [LEGACY_OWNER]: OWNER, [LEGACY_OTHER]: OTHER };
const NOW = Date.parse("2026-11-14T12:00:00.000Z");
const threadId = "thread-1" as never;

const HUB_ORIGIN = "http://hub.test";
const CODEX_HUB_ORIGIN = "http://codex-hub.test";
const provider = {
  instanceId: "claude",
  driver: "claudeAgent",
  auth: { status: "authenticated", type: "customEndpoint", endpoint: HUB_ORIGIN },
} as unknown as ServerProvider;
const hubAccount = (routerAlias: string, email: string) => ({
  id: `${routerAlias}.json`,
  driver: "claudeAgent",
  routerAlias,
  email,
  usageLimits: {
    checkedAt: "2026-11-14T12:00:00.000Z",
    windows: [],
    resetCredits: { availableCount: 1, nextCreditId: `grant-${routerAlias}` },
  },
});
const snapshots = [
  {
    id: "hub",
    kind: "cliproxy",
    origin: HUB_ORIGIN,
    label: "Hub",
    checkedAt: "2026-11-14T12:00:00.000Z",
    accounts: [
      hubAccount(OWNER, "work@example.com"),
      { ...hubAccount(OTHER, "spare@example.com"), plan: "Pro" },
      hubAccount(ELSEWHERE, "work@elsewhere.test"),
    ],
  },
] as unknown as ReadonlyArray<UsageLimitSourceSnapshot>;

const modelSelection = { instanceId: "claude", model: "claude-sonnet-5-5" };
// A Codex instance behind the same hub, for launches that only Claude supports.
const codexProvider = {
  instanceId: "codex",
  driver: "codex",
  auth: { status: "authenticated", type: "customEndpoint", endpoint: HUB_ORIGIN },
} as unknown as ServerProvider;
const withCodex = snapshots.map((source) => ({
  ...source,
  accounts: [
    ...source.accounts,
    { ...hubAccount(CODEX_ACCOUNT, "codex@example.com"), driver: "codex" },
    { ...hubAccount("account-5555555555555555", "codex2@example.com"), driver: "codex" },
  ],
})) as unknown as ReadonlyArray<UsageLimitSourceSnapshot>;

/** The account choice and the recorded move that these commands leave on the routed thread. */
function savedAccount(commands: ReadonlyArray<OrchestrationV2ServerCommand>) {
  const saved = commands.flatMap((command) =>
    command.type === "thread.account-choice.set" ? [command] : [],
  );
  const movedAt = saved.findLast((command) => command.accountMove !== undefined)?.accountMove
    ?.movedAt;
  return {
    id: threadId,
    accountChoice: saved.at(-1)?.accountChoice,
    accountMovedAtByProviderThread: {
      "provider-thread:routed": movedAt == null ? {} : { "native-session": movedAt },
    },
  };
}

function testLayer(input: {
  readonly nativeCopy?: boolean;
  readonly owner?: string | null;
  readonly current?: string | null;
  readonly blockedUntil?: string;
  readonly soleAccount?: boolean;
  // Runs when the router's controls are read, as its account listing arrives.
  readonly onControl?: () => void;
  // Read at each router pick, for an owner that changes between calls.
  readonly ownerRef?: { current: string | null };
  readonly model?: string;
  readonly heldRunId?: string;
  readonly heldCompletedBeforeInterrupt?: boolean;
  // A stall pin's hold, on a router that re-places held requests on a pin change or one before.
  readonly heldByPin?: "moves";
  readonly heldReason?: string;
  readonly shown?: Array<unknown>;
  readonly pins?: Array<Parameters<UsageLimitSources.UsageLimitSources["Service"]["pin"]>[1]>;
  readonly commands?: OrchestrationV2ServerCommand[];
  readonly control?: Effect.Success<
    ReturnType<UsageLimitSources.UsageLimitSources["Service"]["control"]>
  >;
  readonly storedThreads?: ReadonlyArray<unknown>;
  readonly nativeIds?: Record<string, string>;
  readonly settings?: unknown;
  readonly knownSessions?: ReadonlyArray<{ nativeId: string; id: string; title: string }>;
  readonly controls?: Array<unknown>;
  readonly settingsPatches?: Array<unknown>;
  readonly accountChoice?: unknown;
  readonly redemptions?: Array<unknown>;
  readonly picks?: Array<unknown>;
  readonly oldRouter?: boolean;
  // What the hub's router calls an alias now, as UsageLimitSources.routerAlias answers.
  readonly renamed?: Record<string, string>;
  readonly dispatched?: Deferred.Deferred<void>;
  // The stored choice per thread now, where it differs from `accountChoice`.
  readonly choices?: Record<string, unknown>;
  readonly codex?: boolean;
  readonly separateCodexHub?: boolean;
  readonly otherClaudeHub?: boolean;
  readonly claudeEndpoint?: string;
  readonly unpinError?: UsageLimitSourceError;
  readonly previousHubUnavailable?: boolean;
  readonly providerTurns?: ReadonlyArray<unknown>;
  readonly runs?: Array<unknown>;
  readonly messages?: Array<unknown>;
  readonly turnItems?: Array<{ readonly runId: string }>;
  readonly attempts?: Array<unknown>;
  // Runs inside a dispatch, before it returns.
  readonly onDispatch?: { current?: Effect.Effect<unknown> | undefined };
  // The orchestrator refuses a conditional stop because another message would start first.
  readonly refuseConditionalStop?: boolean;
  // Reads the thread's choice and account moves back from `commands`, as the orchestrator does.
  readonly live?: { lastRunOrdinal: number };
  // An HTTP quota source beside the hub, as the private Antigravity source serves.
  readonly quotaSource?: UsageLimitSourceSnapshot;
  readonly movesOnce?: boolean;
  readonly pinError?: UsageLimitSourceError;
}) {
  const runsCodex = input.codex || input.separateCodexHub;
  const current = input.separateCodexHub
    ? ([
        ...snapshots,
        {
          ...withCodex[0]!,
          id: "codex-hub",
          origin: CODEX_HUB_ORIGIN,
          accounts: withCodex[0]!.accounts.filter((account) => account.driver === "codex"),
        },
      ] as ReadonlyArray<UsageLimitSourceSnapshot>)
    : input.codex
      ? withCodex
      : input.soleAccount
        ? snapshots.map((source) => ({ ...source, accounts: source.accounts.slice(0, 1) }))
        : snapshots;
  const sources = [
    ...current,
    ...(input.quotaSource ? [input.quotaSource] : []),
    ...(input.otherClaudeHub
      ? [
          {
            ...snapshots[0]!,
            id: UsageLimitSourceId.make("other-hub"),
            origin: "http://other.test",
          },
        ]
      : []),
  ];
  const claude = input.claudeEndpoint
    ? { ...provider, auth: { ...provider.auth, endpoint: input.claudeEndpoint } }
    : provider;
  const codex = input.separateCodexHub
    ? { ...codexProvider, auth: { ...codexProvider.auth, endpoint: CODEX_HUB_ORIGIN } }
    : codexProvider;
  return Layer.mergeAll(
    Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
      getInstance: () =>
        Effect.succeed({
          enabled: true,
          consumeResetCredit: (creditId: string | undefined) =>
            Effect.sync(() => {
              input.redemptions?.push({ native: creditId });
              return "reset" as const;
            }),
        } as never),
    }),
    Layer.mock(ProviderRegistry.ProviderRegistry)({
      getProviders: Effect.succeed(
        input.nativeCopy
          ? [
              {
                ...provider,
                enabled: true,
                auth: { status: "authenticated" as const, email: "work@example.com" },
                usageLimits: snapshots[0]!.accounts[0]!.usageLimits,
              },
            ]
          : runsCodex
            ? [claude, codex]
            : [claude],
      ),
    }),
    Layer.mock(UsageLimitSources.UsageLimitSources)({
      current: Effect.succeed(sources),
      streamChanges: Stream.make(sources),
      movesOnce: () => Effect.succeed(input.movesOnce === true),
      routerAlias: () => Effect.succeed((alias) => input.renamed?.[alias] ?? alias),
      removedEndAlias: (_sourceId, _hub, alias) => Effect.succeed(input.renamed?.[alias] ?? alias),
      hub: (id) =>
        Effect.succeed(
          input.previousHubUnavailable && id === "hub"
            ? null
            : { url: `http://${id}.test`, managementKey: "key" },
        ),
      nextPick: (_hub, request) =>
        Effect.sync(() => {
          input.picks?.push(request);
          return {
            account: request.kind === "compaction" ? OTHER : OWNER,
            owner: input.ownerRef ? input.ownerRef.current : (input.owner ?? null),
            resetsAt: input.blockedUntil ?? null,
            ...(input.blockedUntil === undefined ? {} : { blocked: true as const }),
            basis: "warm",
            // Older routers ignore `kind` and do not echo it.
            kind: input.oldRouter ? null : (request.kind ?? "next"),
            current: input.current === undefined ? OWNER : input.current,
            switchBelowContextTokens: null,
          };
        }),
      pin: (_hub, pin) =>
        Effect.sync(() => void input.pins?.push(pin)).pipe(
          Effect.andThen(input.pinError ? Effect.fail(input.pinError) : Effect.undefined),
        ),
      unpin: (hub, sessions) =>
        Effect.sync(() => void input.controls?.push({ hub: hub.url, unpin: sessions })).pipe(
          Effect.andThen(input.unpinError ? Effect.fail(input.unpinError) : Effect.void),
        ),
      control: () =>
        Effect.sync(() => {
          input.onControl?.();
          return input.control ?? {};
        }),
      margin: (_hub, margin) => Effect.sync(() => void input.controls?.push({ margin })),
      consumeResetCredit: (credit) =>
        Effect.sync(() => {
          input.redemptions?.push(credit);
          return { outcome: "reset" as const };
        }),
    }),
    Layer.mock(Orchestrator.OrchestratorV2)({
      getThreadRecords: (id, _fields, filter) =>
        Effect.succeed({
          thread: {
            modelSelection: runsCodex
              ? { instanceId: "codex", model: "gpt-5" }
              : { ...modelSelection, ...(input.model ? { model: input.model } : {}) },
            accountChoice: input.choices?.[id] ?? input.accountChoice,
            ...(input.live === undefined ? {} : savedAccount(input.commands ?? [])),
          },
          runs: input.heldCompletedBeforeInterrupt
            ? [{ id: input.heldRunId, status: "failed" }]
            : (input.runs ?? []),
          providerTurns: input.providerTurns ?? [],
          messages: input.messages ?? [],
          attempts: input.attempts ?? [],
          turnItems: (input.turnItems ?? []).filter(
            (item) =>
              filter?.turnItemRunIds === undefined ||
              filter.turnItemRunIds.includes(item.runId as never),
          ),
          providerThreads: [
            {
              providerInstanceId: runsCodex ? "codex" : "claude",
              nativeThreadRef: { nativeId: "native-session" },
            },
            { providerInstanceId: "claude", nativeThreadRef: { nativeId: "older-session" } },
            ...(input.codex
              ? [
                  {
                    providerInstanceId: "claude-other",
                    nativeThreadRef: { nativeId: "other-session" },
                  },
                ]
              : []),
            { nativeThreadRef: null },
          ],
        } as never),
      resolveMessageProviderThread: (id) =>
        Effect.succeed({
          id: ProviderThreadId.make("provider-thread:routed"),
          nativeThreadRef: { nativeId: input.nativeIds?.[id] ?? "native-session" },
          lastRunOrdinal: input.live?.lastRunOrdinal ?? null,
        } as never),
      dispatch: (command) =>
        Effect.gen(function* () {
          input.commands?.push(command);
          if (input.onDispatch?.current) yield* input.onDispatch.current;
          if (
            (input.heldCompletedBeforeInterrupt && command.type === "run.interrupt") ||
            (input.refuseConditionalStop &&
              command.type === "run.interrupt" &&
              command.onlyIfNextMessageId !== undefined)
          ) {
            return yield* new Orchestrator.OrchestratorDispatchError({
              commandId: command.commandId,
              commandType: command.type,
            });
          }
          return { sequence: input.commands?.length ?? 0 } as never;
        }).pipe(
          Effect.tap(() =>
            input.dispatched ? Deferred.succeed(input.dispatched, undefined) : Effect.void,
          ),
        ),
    }),
    Layer.mock(ProjectionStore.ProjectionStoreV2)({
      getThreadsWithAccountChoices: () => Effect.succeed((input.storedThreads ?? []) as never),
      getThreadsByNativeIds: (ids) =>
        Effect.succeed(
          (input.knownSessions ?? []).filter((row) => ids.includes(row.nativeId)) as never,
        ),
    }),
    Layer.mock(ServerSettings.ServerSettingsService)({
      getSettings: Effect.succeed((input.settings ?? { usageLimitSources: {} }) as never),
      streamChanges: Stream.empty,
      updateSettings: (patch) =>
        Effect.sync(() => {
          input.settingsPatches?.push(patch);
          return {} as never;
        }),
    }),
    Layer.succeed(ClaudeKeepWarm.ClaudeKeepWarm, {
      register: () => Effect.void,
      forget: Effect.void,
      find: () =>
        Effect.succeed(
          input.heldRunId === undefined
            ? null
            : ({
                session: {
                  show: (_turn: unknown, hold: unknown) =>
                    Effect.sync(() => void input.shown?.push(hold)),
                },
                turn: {
                  runId: input.heldRunId,
                  hold:
                    input.heldByPin === undefined
                      ? input.heldReason === undefined
                        ? {}
                        : { routerReason: input.heldReason }
                      : {
                          kind: "pin",
                        },
                },
              } as never),
        ),
    }),
  );
}

function setAccount(input: {
  readonly owner: string | null;
  readonly account?: string | null;
  readonly stall?: boolean | undefined;
  readonly heldRunId?: string;
  readonly heldCompletedBeforeInterrupt?: boolean;
  readonly heldByPin?: "moves";
  readonly accountChoice?: unknown;
  readonly control?: NonNullable<Parameters<typeof testLayer>[0]["control"]>;
  readonly renamed?: Record<string, string>;
  readonly codex?: boolean;
  readonly separateCodexHub?: boolean;
  readonly unpinError?: UsageLimitSourceError;
  readonly previousHubUnavailable?: boolean;
  // An HTTP quota source beside the hub, as the private Antigravity source serves.
  readonly quotaSource?: UsageLimitSourceSnapshot;
  readonly movesOnce?: boolean;
  readonly pinError?: UsageLimitSourceError;
}) {
  const pins: Array<Parameters<UsageLimitSources.UsageLimitSources["Service"]["pin"]>[1]> = [];
  const commands: OrchestrationV2ServerCommand[] = [];
  const controls: Array<unknown> = [];
  const shown: Array<unknown> = [];
  const forgottenPins: Array<unknown> = [];
  return Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const routing = yield* ThreadAccountRouting.ThreadAccountRouting;
    const service = yield* ThreadAccountService.make.pipe(
      Effect.provideService(ThreadAccountRouting.ThreadAccountRouting, {
        ...routing,
        forgetPin: (id) => Effect.sync(() => void forgottenPins.push(id)),
      }),
    );
    const stall = "stall" in input ? input.stall : true;
    const result = yield* service
      .set({
        threadId,
        account: (input.account === undefined ? OTHER : input.account) as never,
        ...(stall === undefined ? {} : { stall }),
      })
      .pipe(Effect.result);
    return { result, pins, commands, controls, shown, forgottenPins };
  }).pipe(Effect.provide(testLayer({ ...input, pins, commands, controls, shown })));
}

describe("ThreadAccountService.set", () => {
  it.effect("moves an owned conversation as asked and marks its thinking dropped", () =>
    Effect.gen(function* () {
      const { result, pins, commands } = yield* setAccount({ owner: OWNER });
      expect(Result.isSuccess(result)).toBe(true);
      expect(pins).toMatchObject([
        { sessions: ["native-session"], account: OTHER, stall: true, move: true },
      ]);
      expect(commands).toMatchObject([
        {
          type: "thread.account-choice.set",
          accountChoice: { sourceId: "hub", account: OTHER, stall: true, instanceId: "claude" },
          accountMove: {
            providerThreadId: "provider-thread:routed",
            nativeThreadId: "native-session",
            movedAt: "2026-11-14T12:00:00.000Z",
          },
        },
      ]);
    }),
  );

  // A move nothing used leaves only the old account's thinking in the conversation, so going back
  // must not make the next turn drop it. Any other move must stay recorded, or that thinking is
  // sent to an account that cannot use it.
  it.effect("going back takes back a move only if nothing used it", () => {
    const commands: OrchestrationV2ServerCommand[] = [];
    const live = { lastRunOrdinal: 1 };
    const ownerRef = { current: OWNER as string };
    const runs: Array<unknown> = [];
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const accounts = yield* ThreadAccountService.make;
      const choose = Effect.fnUntraced(function* (account: string | null, stall = false) {
        yield* TestClock.adjust("1 second");
        yield* accounts.set({ threadId, account: account as never, stall });
        return savedAccount(commands).accountMovedAtByProviderThread["provider-thread:routed"][
          "native-session"
        ];
      });
      expect(yield* choose(OTHER)).toBeDefined();
      expect(yield* choose(OWNER)).toBeUndefined();
      expect(yield* choose(OTHER)).toBeDefined();
      expect(yield* choose(null)).toBeUndefined();

      // The wake of background work runs on the new account, in the process with the old thinking.
      const used = yield* choose(OTHER);
      live.lastRunOrdinal += 1;
      ownerRef.current = OTHER;
      expect(yield* choose(OTHER, true)).toBe(used);
      expect(yield* choose(ELSEWHERE)).not.toBe(used);
      expect(yield* choose(OTHER)).toBe(used);

      // A subagent's request can use the move without a turn of the thread.
      const usedBySubagent = yield* choose(OWNER);
      ownerRef.current = OWNER;
      expect(yield* choose(null)).toBe(usedBySubagent);
      const first = yield* choose(OTHER);
      ownerRef.current = OTHER;
      yield* choose(ELSEWHERE);
      expect(yield* choose(OTHER)).toBe(first);

      runs.push({ id: "run-active", status: "running" });
      const duringTurn = yield* choose(OWNER);
      expect(yield* choose(null)).toBe(duringTurn);
    }).pipe(Effect.provide(testLayer({ ownerRef, commands, live, runs })));
  });

  it.effect("lets the router re-place holds after ordinary pin changes", () =>
    Effect.gen(function* () {
      const { pins, commands } = yield* setAccount({ owner: null, heldRunId: "run-7" });
      expect(pins).toMatchObject([{ account: OTHER, move: false }]);
      expect(commands[0]).not.toHaveProperty("accountMove");
      expect(commands.map((command) => command.type)).toEqual(["thread.account-choice.set"]);
      for (const account of [OTHER, null]) {
        const moves = yield* setAccount({
          owner: null,
          account,
          heldRunId: "run-8",
          heldByPin: "moves",
          accountChoice: { sourceId: "hub", account: OWNER, stall: true },
        });
        expect(moves.commands.map((command) => command.type)).toEqual([
          "thread.account-choice.set",
        ]);
        expect(moves.shown).toEqual([]);
      }
    }),
  );

  it.effect.each([false, true])(
    "restarts a moved held request (already terminal: %s)",
    (heldCompletedBeforeInterrupt) =>
      Effect.gen(function* () {
        const { commands, result } = yield* setAccount({
          owner: OWNER,
          heldRunId: "run-7",
          heldByPin: "moves",
          heldCompletedBeforeInterrupt,
        });
        expect(Result.isSuccess(result)).toBe(true);
        expect(commands).toMatchObject([
          {
            type: "thread.account-choice.set",
            accountMove: { movedAt: "2026-11-14T12:00:00.000Z" },
          },
          { type: "message.dispatch", text: "Continue where you left off." },
          { type: "run.interrupt", runId: "run-7" },
        ]);
      }),
  );

  it.effect.each([
    { stall: true, writes: false },
    { stall: false, writes: true },
  ])("only rewrites a saved choice when its live pin differs ($stall)", ({ stall, writes }) =>
    Effect.gen(function* () {
      const { pins, commands, forgottenPins } = yield* setAccount({
        owner: null,
        heldRunId: "run-7",
        accountChoice: { sourceId: "hub", account: OTHER, stall: true, instanceId: "claude" },
        control: { pins: [{ account: OTHER, session: "claude:native-session", stall }] },
      });
      expect(pins).toHaveLength(writes ? 1 : 0);
      expect(commands.map((command) => command.type)).toEqual(
        writes ? ["thread.account-choice.set"] : [],
      );
      // Dec 9: a coordinator re-set the same account repeatedly, and each set made the delegate's
      // next turn re-pin, labelling its warm router hold cold. An unchanged pin keeps the memory.
      expect(forgottenPins).toEqual(writes ? [threadId] : []);
    }),
  );

  it.effect.each([
    {
      name: "keeps the stored wait setting when only the account changes",
      account: OTHER,
      stall: true,
    },
    {
      name: "keeps it for a choice stored under the account's legacy alias",
      account: OTHER,
      stored: LEGACY_OTHER,
      stall: true,
    },
    { name: "falls back by default on a newly chosen account", account: OWNER, stall: false },
  ])("$name", ({ account, stored, stall }) =>
    Effect.gen(function* () {
      const { pins } = yield* setAccount({
        owner: null,
        account,
        stall: undefined,
        accountChoice: { sourceId: "hub", account: stored ?? OTHER, stall: true },
        renamed: RENAMED,
      });
      expect(pins).toMatchObject([{ account, stall }]);
    }),
  );

  it.effect.each([
    { name: "a new pick", stored: undefined },
    { name: "a stopped wait", stored: { sourceId: "hub", account: OTHER, stall: true } },
    // The router ignores the plain pin an older version left, so the same pick must move again.
    { name: "a pick of the plainly pinned account", stored: { sourceId: "hub", account: OTHER } },
    {
      name: "a pick moved there before the router had one-time moves",
      stored: { sourceId: "hub", account: OTHER },
      move: true,
    },
  ])("sends $name as a one-time move and marks it as sent", ({ stored, move }) =>
    Effect.gen(function* () {
      const { pins, commands } = yield* setAccount({
        owner: null,
        stall: false,
        movesOnce: true,
        accountChoice: stored && { stall: false, instanceId: "claude", ...stored },
        control: { pins: [{ session: "native-session", account: OTHER, move }] } as never,
      });
      expect(pins).toMatchObject([{ account: OTHER, stall: false, move: true, once: true }]);
      expect(pins[0]).not.toHaveProperty("renew");
      expect(commands).toMatchObject([
        { accountChoice: { stall: false, movePin: { threadId, session: "native-session" } } },
      ]);
    }),
  );

  // The failed call can still reach the router, so the next turns must know which pin to look for.
  it.effect.each([
    { name: "a new pick", account: OWNER, tag: "Failure", stored: { account: OTHER, stall: true } },
    { name: "a stopped wait", account: OTHER, tag: "Success", stored: { stall: false } },
  ])("remembers $name whose move was not confirmed", ({ account, tag, stored }) =>
    Effect.gen(function* () {
      const { result, pins, commands } = yield* setAccount({
        owner: null,
        account,
        stall: false,
        movesOnce: true,
        accountChoice: { sourceId: "hub", account: OTHER, stall: true, instanceId: "claude" },
        pinError: new UsageLimitSourceError({ detail: "503" }),
      });
      expect(result._tag).toBe(tag);
      expect(commands).toMatchObject([
        {
          accountChoice: stored,
          lateMove: {
            threadId,
            account,
            session: "native-session",
            expiresAt: pins[0]!.expiresAt,
          },
        },
      ]);
    }),
  );

  it.effect.each([
    { name: "an alias", account: OTHER, pinned: OTHER },
    { name: "an alias the router renamed", account: LEGACY_OTHER, pinned: OTHER },
    { name: "an email in any case", account: "Spare@Example.COM", pinned: OTHER },
    { name: "a unique local part", account: "spare", pinned: OTHER },
    { name: "the name t3_usage shows", account: "spare@example.com (pro)", pinned: OTHER },
    {
      name: "the name t3_usage shows beside a same-plan account of the other provider",
      account: "spare@example.com (Pro, Claude)",
      pinned: OTHER,
    },
    { name: "a full email whose local part is shared", account: "work@example.com", pinned: OWNER },
    {
      name: "a shared local part",
      account: "work",
      error:
        '"work" matches several accounts: work@example.com, work@elsewhere.test. Use one of those names.',
    },
    {
      name: "an unknown name",
      account: "nobody",
      error:
        'No account on this thread\'s CLI Proxy hub is named "nobody". Choose one of: work@example.com, spare@example.com (Pro), work@elsewhere.test.',
    },
  ])("resolves $name to an account", ({ account, pinned, error }) =>
    Effect.gen(function* () {
      const { result, pins } = yield* setAccount({ owner: null, account, renamed: RENAMED });
      if (error === undefined) {
        expect(pins).toMatchObject([{ account: pinned }]);
      } else {
        expect(Result.isFailure(result) && result.failure.detail).toBe(error);
        expect(pins).toEqual([]);
      }
    }),
  );

  it.effect("picks by the router's new alias while the snapshot still has the old one", () =>
    Effect.gen(function* () {
      const NEW = "account-4444444444444444";
      const { pins, commands } = yield* setAccount({
        owner: null,
        account: NEW,
        renamed: { [OTHER]: NEW, [OWNER]: "account-5555555555555555" },
      });
      expect(pins).toMatchObject([{ account: NEW }]);
      expect(commands[0]).toMatchObject({ accountChoice: { account: NEW } });
      const state = yield* Effect.gen(function* () {
        const service = yield* ThreadAccountService.make;
        return yield* service.state({ threadId, modelSelection: modelSelection as never });
      }).pipe(Effect.provide(testLayer({ renamed: { [OWNER]: NEW } })));
      // The router's pick (OWNER in the stale snapshot) keeps its "in use" mark.
      expect(state?.next).toBe(NEW);
      expect(state?.accounts.map((account) => account.routerAlias)).toContain(NEW);
    }),
  );

  it.effect.each([
    { separateCodexHub: false, hubs: ["http://hub.test"] },
    { separateCodexHub: true, hubs: ["http://hub.test", "http://codex-hub.test"] },
  ])("unpins current and historical sessions on $hubs", ({ separateCodexHub, hubs }) =>
    Effect.gen(function* () {
      const { controls, commands } = yield* setAccount({
        owner: null,
        account: null,
        accountChoice: { sourceId: "hub", account: OTHER, stall: true },
        separateCodexHub,
      });
      expect(controls).toEqual(
        hubs.map((hub) => ({ hub, unpin: ["native-session", "older-session"] })),
      );
      expect(commands).toMatchObject([{ type: "thread.account-choice.set", accountChoice: null }]);
    }),
  );

  it.effect.each([null, OTHER])(
    "saves %s when the waiting account's control API is unavailable",
    (account) =>
      Effect.gen(function* () {
        const { commands, result } = yield* setAccount({
          owner: null,
          account,
          stall: false,
          accountChoice: { sourceId: "hub", account: OTHER, stall: true },
          previousHubUnavailable: true,
        });
        expect(result).toMatchObject({ _tag: "Success", success: "pin-may-linger" });
        expect(commands).toMatchObject([
          {
            type: "thread.account-choice.set",
            accountChoice: account === null ? null : { account, stall: false },
          },
        ]);
      }),
  );

  it.effect("rejects Codex wait before changing either hub", () =>
    Effect.gen(function* () {
      const { result, pins, commands, controls } = yield* setAccount({
        owner: null,
        account: CODEX_ACCOUNT,
        stall: true,
        accountChoice: { sourceId: "hub", account: OTHER, stall: true, instanceId: "claude" },
        separateCodexHub: true,
      });
      expect(Result.isFailure(result) && result.failure.detail).toContain(
        "waitWhenOut works only for Claude threads",
      );
      expect(pins).toEqual([]);
      expect(commands).toEqual([]);
      expect(controls).toEqual([]);
    }),
  );

  it.effect("turns off a legacy Codex wait when saving its account again", () =>
    Effect.gen(function* () {
      const { result, pins, commands } = yield* setAccount({
        owner: null,
        account: CODEX_ACCOUNT,
        stall: undefined,
        accountChoice: {
          sourceId: "codex-hub",
          account: CODEX_ACCOUNT,
          stall: true,
          instanceId: "codex",
        },
        separateCodexHub: true,
      });
      expect(Result.isSuccess(result)).toBe(true);
      expect(pins).toMatchObject([{ account: CODEX_ACCOUNT, stall: false }]);
      expect(commands).toMatchObject([
        {
          type: "thread.account-choice.set",
          accountChoice: { account: CODEX_ACCOUNT, stall: false },
        },
      ]);
    }),
  );

  it.effect.each([
    {
      name: "unpins the former instance's sessions on a shared hub",
      instanceId: "claude",
      sessions: ["older-session"],
    },
    {
      name: "clears historical pins for a choice without an instance on a shared hub",
      instanceId: undefined,
      sessions: ["older-session", "other-session"],
    },
    {
      name: "keeps other pins when changing the account within one instance on a shared hub",
      instanceId: "codex",
      sessions: [],
    },
  ])("$name", ({ instanceId, sessions }) =>
    Effect.gen(function* () {
      const { controls, pins, commands, result } = yield* setAccount({
        owner: null,
        account: CODEX_ACCOUNT,
        stall: false,
        codex: true,
        accountChoice: {
          sourceId: "hub",
          account: instanceId === "codex" ? "account-5555555555555555" : OTHER,
          stall: instanceId !== "codex",
          ...(instanceId === undefined ? {} : { instanceId }),
        },
      });
      expect(Result.isSuccess(result)).toBe(true);
      expect(controls).toEqual(
        sessions.length ? [{ hub: "http://hub.test", unpin: sessions }] : [],
      );
      expect(pins).toMatchObject([{ sessions: ["native-session"], account: CODEX_ACCOUNT }]);
      expect(commands).toMatchObject([
        {
          type: "thread.account-choice.set",
          accountChoice: { sourceId: "hub", account: CODEX_ACCOUNT, instanceId: "codex" },
        },
      ]);
    }),
  );

  it.effect.each([
    { name: "clears the previous hub's pins before saving the new choice" },
    {
      name: "keeps the saved choice when the previous hub refuses cleanup",
      unpinError: new UsageLimitSourceError({ detail: "The previous hub rejected the request." }),
    },
    {
      name: "keeps the saved choice when the previous hub cannot be looked up",
      previousHubUnavailable: true,
    },
  ])("$name", ({ unpinError, previousHubUnavailable }) =>
    Effect.gen(function* () {
      const { commands, controls, pins, result } = yield* setAccount({
        owner: null,
        account: CODEX_ACCOUNT,
        stall: false,
        accountChoice: { sourceId: "hub", account: OTHER, stall: true, instanceId: "claude" },
        separateCodexHub: true,
        ...(unpinError === undefined ? {} : { unpinError }),
        ...(previousHubUnavailable === undefined ? {} : { previousHubUnavailable }),
      });
      expect(controls).toEqual(
        previousHubUnavailable
          ? []
          : [{ hub: "http://hub.test", unpin: ["native-session", "older-session"] }],
      );
      if (unpinError || previousHubUnavailable) {
        expect(Result.isFailure(result) && result.failure.detail).toContain(
          unpinError?.detail ?? "The previous CLI Proxy hub is unavailable.",
        );
        expect(pins).toEqual([]);
        expect(commands).toEqual([]);
      } else {
        expect(Result.isSuccess(result)).toBe(true);
        expect(pins).toMatchObject([{ sessions: ["native-session"], account: CODEX_ACCOUNT }]);
        expect(commands).toMatchObject([
          {
            type: "thread.account-choice.set",
            accountChoice: { sourceId: "codex-hub", instanceId: "codex", account: CODEX_ACCOUNT },
          },
        ]);
      }
    }),
  );
});

describe("ThreadAccountService.move", () => {
  it.effect("compacts a large warm conversation on its account before moving it", () => {
    const pins: Array<Parameters<UsageLimitSources.UsageLimitSources["Service"]["pin"]>[1]> = [];
    const commands: OrchestrationV2ServerCommand[] = [];
    const runs: Array<{ id: string; userMessageId: unknown; status: string }> = [];
    const providerThreadId = ProviderThreadId.make("provider-thread:routed");
    const compaction = (runId: string) => ({
      type: "compaction",
      status: "completed",
      runId,
      providerThreadId,
      completedAt: DateTime.makeUnsafe(NOW - 1_000),
    });
    const turnItems = [compaction("run:other")];
    const attempts: Array<unknown> = [];
    // A run that completed its own compaction in the moved conversation.
    const compacted = (run: { id: string; status: string }) => {
      run.status = "completed";
      turnItems.push(compaction(run.id));
      attempts.push({ runId: run.id, providerThreadId, nativeThreadId: "native-session" });
    };
    const onDispatch: { current?: Effect.Effect<unknown> | undefined } = {};
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const routing = yield* ThreadAccountRouting.make;
      const service = yield* ThreadAccountService.make.pipe(
        Effect.provideService(ThreadAccountRouting.ThreadAccountRouting, routing),
      );
      const turnStartOn = (nativeId: string) =>
        routing.prepareTurn({
          appThread: { id: threadId, accountChoice: null } as never,
          providerThread: {
            id: providerThreadId,
            driver: "claudeAgent",
            providerInstanceId: "claude",
            nativeThreadRef: { nativeId },
          } as never,
          loadCompactions: Effect.succeed([]),
        });
      const turnStart = turnStartOn("native-session");
      const move = Effect.gen(function* () {
        expect(yield* service.move({ threadId, account: OTHER, stall: true })).toBe("pending");
        const command = commands.at(-1) as unknown as { messageId: never };
        // An agent's /compact never joins another compaction: the move needs this run's own.
        expect(command).toMatchObject({
          type: "message.dispatch",
          text: "/compact",
          createdBy: "agent",
          modelSelection,
          dispatchMode: { type: "queue_after_active" },
        });
        // Its warm-only intent lives in the persisted message id, which outlives the move.
        expect(ThreadAccountRouting.isAccountMoveCompaction(command.messageId)).toBe(true);
        const run = {
          id: `run:${runs.length}`,
          userMessageId: command.messageId,
          status: "queued",
        };
        runs.push(run);
        return run;
      });

      const first = yield* move;
      // T3 pins nothing for the compaction: its turn runs warm-only on the router.
      first.status = "running";
      expect(yield* turnStart).toBe(false);
      expect(pins).toEqual([]);
      expect(yield* service.pendingMove(threadId)).toEqual({
        account: "spare@example.com (Pro)",
        waitWhenOut: true,
      });
      // A change that fails leaves the waiting move in place.
      const refused = yield* service
        .set({ threadId, account: "unlisted@example.com" as never, stall: true })
        .pipe(Effect.result);
      expect(Result.isFailure(refused)).toBe(true);
      // Its run ending without its own compaction drops the move, whatever else compacted.
      first.status = "completed";
      expect(yield* service.pendingMove(threadId)).toBeNull();
      expect(yield* turnStart).toBe(false);
      expect(pins).toEqual([]);

      // A turn starting while the next move's /compact is still being dispatched keeps the move.
      yield* TestClock.adjust("1 second");
      onDispatch.current = turnStart.pipe(Effect.orDie);
      const second = yield* move;
      onDispatch.current = undefined;
      // A stale copy of the move cannot unset its committed dispatch.
      const current = yield* routing.pendingMove(threadId);
      expect(current?.dropsThinking).toBe(true);
      yield* routing.deferMove({ ...current!, dispatched: false });
      expect((yield* routing.pendingMove(threadId))?.dispatched).toBe(true);
      // Its compaction cannot move a turn in another conversation.
      compacted(second);
      expect(yield* turnStartOn("other-session")).toBe(false);
      expect(yield* service.pendingMove(threadId)).toBeNull();
      expect(pins).toEqual([]);

      yield* TestClock.adjust("1 second");
      compacted(yield* move);
      // The first turn after its compaction moves before its first request.
      expect(yield* turnStart).toBe(true);
      expect(pins).toMatchObject([
        { sessions: ["native-session"], account: OTHER, stall: true, move: true },
      ]);
      expect(commands.at(-1)).toMatchObject({
        type: "thread.account-choice.set",
        accountChoice: { account: OTHER, stall: true },
      });
      expect(yield* service.pendingMove(threadId)).toBeNull();
    }).pipe(
      Effect.scoped,
      Effect.provide(
        testLayer({
          owner: OWNER,
          pins,
          commands,
          runs,
          turnItems,
          attempts,
          onDispatch,
          providerTurns: [
            {
              providerThreadId,
              tokenUsage: {
                usedTokens: 143_000,
                promptCacheExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + 30 * 60_000)),
                updatedAt: DateTime.formatIso(DateTime.makeUnsafe(NOW)),
              },
            },
          ],
        }),
      ),
    );
  });
});

describe("ThreadAccountService.move (unowned cache)", () => {
  const providerThreadId = ProviderThreadId.make("provider-thread:routed");
  const warmUsage = (usedTokens: number, expiresInMs: number) => [
    {
      providerThreadId,
      tokenUsage: {
        usedTokens,
        promptCacheExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + expiresInMs)),
        updatedAt: DateTime.formatIso(DateTime.makeUnsafe(NOW)),
      },
    },
  ];
  const warm = warmUsage(190_000, 30 * 60_000);
  // Opus has no account-bound thinking, so the router names no owner; its cache still sits warm
  // on the router's current account (2026-12-03: such a move applied before its compaction).
  it.effect.each([
    { name: "compacts a large warm conversation first", usage: warm, result: "pending" },
    {
      name: "compacts first when the stored pin is the warm account",
      usage: warm,
      choice: OWNER,
      result: "pending",
    },
    {
      name: "moves a cold conversation at once",
      usage: warmUsage(190_000, -60_000),
      result: "applied",
    },
    {
      name: "moves a small conversation at once",
      usage: warmUsage(10_000, 30 * 60_000),
      result: "applied",
    },
    // Turn starts renew that pin, and the router skips a warm-only compaction pinned elsewhere.
    {
      name: "moves at once when the stored pin spilled off the warm account",
      usage: warm,
      choice: ELSEWHERE,
      result: "applied",
    },
    // A router-only pin stays through turn starts, so the same holds for it.
    {
      name: "compacts first when a router-only pin is the warm account",
      usage: warm,
      routerPin: OWNER,
      result: "pending",
    },
    {
      name: "moves at once when a router-only pin is off the warm account",
      usage: warm,
      routerPin: ELSEWHERE,
      result: "applied",
    },
    // A warm stall's request stops; the proxy sends the compaction unheld to the warm account.
    {
      name: "compacts a warm stall's held request first",
      usage: warm,
      held: true,
      result: "pending",
    },
    // The router lets that compaction past its reserve and short-session cap (rule cache-keeping).
    ...(["protected_reserve", "short_cap"] as const).map((heldReason) => ({
      name: `compacts a stall behind ${heldReason} first`,
      usage: warm,
      held: true,
      heldReason,
      result: "pending" as const,
    })),
    // A pin's compaction would wait too. The router re-places the held request on the new pin.
    {
      name: "moves a pin hold's request at once",
      usage: warm,
      held: true,
      heldByPin: "moves",
      result: "applied",
    },
  ] as const)("$name", (row) => {
    const pins: Array<Parameters<UsageLimitSources.UsageLimitSources["Service"]["pin"]>[1]> = [];
    const commands: OrchestrationV2ServerCommand[] = [];
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const service = yield* ThreadAccountService.make;
      expect(yield* service.move({ threadId, account: OTHER, stall: false })).toBe(row.result);
      if (row.result === "pending") {
        expect(pins).toEqual([]);
        expect(commands).toMatchObject([
          {
            type: "message.dispatch",
            text: "/compact",
            modelSelection: { model: "claude-opus-5-5" },
          },
          // The held turn continues on the new account once the compaction finishes.
          ...("held" in row
            ? [
                { type: "run.interrupt", runId: "run-7" },
                {
                  type: "message.dispatch",
                  text: "Continue where you left off.",
                  afterCompactionMessageId: (commands[0] as { messageId?: unknown }).messageId,
                },
              ]
            : []),
        ]);
      } else {
        // No owner, so nothing signed thinking for another account: nothing to drop.
        expect(pins).toMatchObject([{ account: OTHER, move: false }]);
        expect(commands.map((command) => command.type)).toEqual(["thread.account-choice.set"]);
        expect(commands[0]).not.toHaveProperty("accountMove");
      }
    }).pipe(
      Effect.provide(
        testLayer({
          owner: null,
          model: "claude-opus-5-5",
          pins,
          commands,
          providerTurns: row.usage,
          ...("held" in row ? { heldRunId: "run-7" } : {}),
          ...("heldByPin" in row ? { heldByPin: row.heldByPin } : {}),
          ...("heldReason" in row ? { heldReason: row.heldReason } : {}),
          ...("routerPin" in row
            ? { control: { pins: [{ session: "native-session", account: row.routerPin }] } }
            : {}),
          ...("choice" in row
            ? {
                accountChoice: {
                  sourceId: "hub",
                  account: row.choice,
                  stall: false,
                  instanceId: "claude",
                },
              }
            : {}),
        }),
      ),
    );
  });
});

describe("ThreadAccountService.move (held warm stall)", () => {
  const heldSetup = () => {
    const providerThreadId = ProviderThreadId.make("provider-thread:routed");
    const pins: Array<Parameters<UsageLimitSources.UsageLimitSources["Service"]["pin"]>[1]> = [];
    const commands: OrchestrationV2ServerCommand[] = [];
    const turnItems: Array<Record<string, unknown>> = [];
    const attempts: Array<unknown> = [];
    // A message sent while the request was held; it would run first on the held account.
    const runs: Array<Record<string, unknown>> = [
      {
        id: "run-q",
        status: "queued",
        userMessageId: "message-q",
        ordinal: 1,
        queuePosition: 1,
        requestedAt: DateTime.makeUnsafe(NOW - 60_000),
      },
    ];
    const onDispatch: { current?: Effect.Effect<unknown> | undefined } = {
      current: Effect.sync(() => {
        const command = commands.at(-1);
        if (command?.type === "message.dispatch" && command.text === "/compact") {
          runs.push({
            id: "run-compact",
            status: "queued",
            userMessageId: command.messageId,
            ordinal: 2,
            queuePosition: 2,
            requestedAt: DateTime.makeUnsafe(NOW),
          });
        }
      }),
    };
    const layer = (refuseConditionalStop: boolean) =>
      testLayer({
        owner: null,
        model: "claude-opus-5-5",
        pins,
        commands,
        runs: runs as never,
        turnItems: turnItems as never,
        attempts,
        onDispatch,
        heldRunId: "run-7",
        refuseConditionalStop,
        providerTurns: [
          {
            providerThreadId,
            tokenUsage: {
              usedTokens: 190_000,
              promptCacheExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + 30 * 60_000)),
              updatedAt: DateTime.formatIso(DateTime.makeUnsafe(NOW)),
            },
          },
          // The held request's own turn, which never got an answer to report usage.
          { providerThreadId },
        ],
      });
    return { providerThreadId, pins, commands, turnItems, attempts, runs, layer };
  };

  it.effect.each([false, true])("compacts with a pending message (FYI: %s)", (fyi) => {
    const setup = heldSetup();
    if (fyi) setup.runs[0]!.inboxOnly = true;
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const routing = yield* ThreadAccountRouting.make;
      const service = yield* ThreadAccountService.make.pipe(
        Effect.provideService(ThreadAccountRouting.ThreadAccountRouting, routing),
      );
      expect(yield* service.move({ threadId, account: OTHER, requireCompaction: true })).toBe(
        "pending",
      );
      const compactionId = (setup.commands[0] as { messageId?: unknown }).messageId;
      // The stop is conditional on the compaction starting next; the continuation follows it.
      expect(setup.commands).toMatchObject([
        { type: "message.dispatch", text: "/compact" },
        ...(fyi
          ? []
          : [{ type: "queued-run.reorder", runId: "run-compact", beforeRunId: "run-q" }]),
        { type: "run.interrupt", runId: "run-7", onlyIfNextMessageId: compactionId },
        {
          type: "message.dispatch",
          text: "Continue where you left off.",
          afterCompactionMessageId: compactionId,
        },
      ]);
      expect(setup.pins).toEqual([]);

      expect(setup.runs.find((run) => run.id === "run-q")).toMatchObject({ status: "queued" });

      // The compaction completes on the warm account, and the continuation's turn starts.
      const compaction = setup.runs.find((run) => run.id === "run-compact")!;
      compaction.status = "completed";
      setup.turnItems.push({
        type: "compaction",
        status: "completed",
        runId: "run-compact",
        providerThreadId: setup.providerThreadId,
        completedAt: DateTime.makeUnsafe(NOW + 1_000),
      });
      setup.attempts.push({
        runId: "run-compact",
        providerThreadId: setup.providerThreadId,
        nativeThreadId: "native-session",
      });
      yield* routing.prepareTurn({
        appThread: { id: threadId, accountChoice: null } as never,
        providerThread: {
          id: setup.providerThreadId,
          driver: "claudeAgent",
          providerInstanceId: "claude",
          nativeThreadRef: { nativeId: "native-session" },
        } as never,
        loadCompactions: Effect.succeed([]),
      });
      // The continuation starts pinned to the chosen account.
      expect(setup.pins).toMatchObject([{ sessions: ["native-session"], account: OTHER }]);
      expect(setup.commands.at(-1)).toMatchObject({
        type: "thread.account-choice.set",
        accountChoice: { account: OTHER },
      });
      expect(yield* service.pendingMove(threadId)).toBeNull();
    }).pipe(Effect.scoped, Effect.provide(setup.layer(false)));
  });

  it.effect("withdraws the move when another message got ahead of its compaction", () => {
    const setup = heldSetup();
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const routing = yield* ThreadAccountRouting.make;
      const service = yield* ThreadAccountService.make.pipe(
        Effect.provideService(ThreadAccountRouting.ThreadAccountRouting, routing),
      );
      const result = yield* service
        .move({ threadId, account: OTHER, requireCompaction: true })
        .pipe(Effect.result);
      expect(Result.isFailure(result) && result.failure.detail).toContain("queued ahead");
      // The held request was not stopped, no continuation was queued and nothing moves.
      expect(setup.commands.map((command) => command.type)).toEqual([
        "message.dispatch",
        "queued-run.reorder",
        "run.interrupt",
        "queued-run.cancel",
      ]);
      expect(setup.commands.at(-1)).toMatchObject({ runId: "run-compact" });
      expect(yield* service.pendingMove(threadId)).toBeNull();
      expect(setup.pins).toEqual([]);
    }).pipe(Effect.scoped, Effect.provide(setup.layer(true)));
  });

  it.effect.each([
    {
      name: "a pin hold",
      heldByPin: "moves" as const,
      usedTokens: 190_000,
      runs: [],
      messages: [],
    },
    { name: "a small context", heldByPin: undefined, usedTokens: 10_000, runs: [], messages: [] },
    // Stopping a held compaction, such as an earlier move's, for another would strand both.
    {
      name: "a held compaction",
      heldByPin: undefined,
      usedTokens: 190_000,
      runs: [{ id: "run-7", status: "running", userMessageId: "message-7", ordinal: 1 }],
      messages: [{ id: "message-7", role: "user", text: "/compact", attachments: [] }],
    },
    // A steer runs before any reordered message, so it would go to the held account first.
    {
      name: "a steer queued during the stall",
      heldByPin: undefined,
      usedTokens: 190_000,
      runs: [
        {
          id: "run-steer",
          status: "queued",
          deliveryIntent: "steer",
          userMessageId: "message-steer",
          ordinal: 1,
          queuePosition: 1,
          requestedAt: DateTime.makeUnsafe(NOW - 60_000),
        },
      ],
      messages: [],
    },
    {
      name: "an automatic delivery queued during the stall",
      heldByPin: undefined,
      usedTokens: 190_000,
      runs: [
        {
          id: "run-notice",
          status: "queued",
          userMessageId: "message-notice",
          ordinal: 1,
          queuePosition: 1,
          requestedAt: DateTime.makeUnsafe(NOW - 60_000),
        },
      ],
      messages: [
        {
          id: "message-notice",
          role: "user",
          text: "Delegated task completed",
          attachments: [],
          delegatedCompletion: { taskIds: ["task-child"] },
        },
      ],
    },
  ])("refuses an explicit compact and switch for $name instead of switching", (row) =>
    Effect.gen(function* () {
      const pins: Array<Parameters<UsageLimitSources.UsageLimitSources["Service"]["pin"]>[1]> = [];
      const commands: OrchestrationV2ServerCommand[] = [];
      yield* TestClock.setTime(NOW);
      const result = yield* Effect.gen(function* () {
        const service = yield* ThreadAccountService.make;
        return yield* service
          .move({ threadId, account: OTHER, requireCompaction: true })
          .pipe(Effect.result);
      }).pipe(
        Effect.provide(
          testLayer({
            owner: null,
            model: "claude-opus-5-5",
            pins,
            commands,
            heldRunId: "run-7",
            runs: row.runs,
            messages: row.messages,
            ...(row.heldByPin === undefined ? {} : { heldByPin: row.heldByPin }),
            providerTurns: [
              {
                providerThreadId: ProviderThreadId.make("provider-thread:routed"),
                tokenUsage: {
                  usedTokens: row.usedTokens,
                  promptCacheExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + 30 * 60_000)),
                  updatedAt: DateTime.formatIso(DateTime.makeUnsafe(NOW)),
                },
              },
            ],
          }),
        ),
      );
      expect(Result.isFailure(result) && result.failure.detail).toContain("can't compact");
      expect(pins).toEqual([]);
      expect(commands).toEqual([]);
    }),
  );
});

describe("ThreadAccountService.move (unowned cache, after compaction)", () => {
  // The turn after the compaction can run another model on the same session: whether it drops
  // thinking follows the owner the router names when the move applies, not when it deferred.
  it.effect.each([
    { name: "keeps thinking when the conversation still has no owner", ownerAtApply: null },
    { name: "drops thinking when an owner appeared since", ownerAtApply: OWNER },
  ] as const)("$name", ({ ownerAtApply }) => {
    const ownerRef: { current: string | null } = { current: null };
    const pins: Array<Parameters<UsageLimitSources.UsageLimitSources["Service"]["pin"]>[1]> = [];
    const commands: OrchestrationV2ServerCommand[] = [];
    const runs: Array<{ id: string; userMessageId: unknown; status: string }> = [];
    const providerThreadId = ProviderThreadId.make("provider-thread:routed");
    const turnItems: Array<{ readonly runId: string }> = [];
    const attempts: Array<unknown> = [];
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const routing = yield* ThreadAccountRouting.make;
      const service = yield* ThreadAccountService.make.pipe(
        Effect.provideService(ThreadAccountRouting.ThreadAccountRouting, routing),
      );
      expect(yield* service.move({ threadId, account: OTHER, stall: false })).toBe("pending");
      expect((yield* routing.pendingMove(threadId))?.dropsThinking).toBe(false);
      const command = commands.at(-1) as unknown as { messageId: never };
      runs.push({ id: "run:0", userMessageId: command.messageId, status: "completed" });
      turnItems.push({
        type: "compaction",
        status: "completed",
        runId: "run:0",
        providerThreadId,
        completedAt: DateTime.makeUnsafe(NOW - 1_000),
      } as never);
      attempts.push({ runId: "run:0", providerThreadId, nativeThreadId: "native-session" });
      ownerRef.current = ownerAtApply;
      expect(
        yield* routing.prepareTurn({
          appThread: { id: threadId, accountChoice: null } as never,
          providerThread: {
            id: providerThreadId,
            driver: "claudeAgent",
            providerInstanceId: "claude",
            nativeThreadRef: { nativeId: "native-session" },
          } as never,
          loadCompactions: Effect.succeed([]),
        }),
      ).toBe(ownerAtApply !== null);
      expect(pins).toMatchObject([
        { sessions: ["native-session"], account: OTHER, move: ownerAtApply !== null },
      ]);
      expect(commands.at(-1)).toMatchObject({
        type: "thread.account-choice.set",
        accountChoice: { account: OTHER },
      });
      if (ownerAtApply === null) expect(commands.at(-1)).not.toHaveProperty("accountMove");
      else expect(commands.at(-1)).toHaveProperty("accountMove");
    }).pipe(
      Effect.scoped,
      Effect.provide(
        testLayer({
          ownerRef,
          model: "claude-opus-5-5",
          pins,
          commands,
          runs,
          turnItems,
          attempts,
          providerTurns: [
            {
              providerThreadId,
              tokenUsage: {
                usedTokens: 190_000,
                promptCacheExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(NOW + 30 * 60_000)),
                updatedAt: DateTime.formatIso(DateTime.makeUnsafe(NOW - 5_000)),
              },
            },
          ],
        }),
      ),
    );
  });
});

describe("ThreadAccountService.launchChoice", () => {
  it.effect("selects the account hub at the provider endpoint when both hubs list Claude", () =>
    Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      const choice = yield* service.launchChoice({
        instanceId: provider.instanceId,
        account: "spare@example.com",
        stall: false,
      });
      expect(choice).toMatchObject({ sourceId: "hub", account: OTHER });
    }).pipe(Effect.provide(testLayer({ otherClaudeHub: true }))),
  );

  it.effect("refuses an account on an unrelated hub even if it is the only hub", () =>
    Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      const choice = yield* service
        .launchChoice({
          instanceId: provider.instanceId,
          account: "spare@example.com",
          stall: false,
        })
        .pipe(Effect.result);
      expect(Result.isFailure(choice)).toBe(true);
    }).pipe(Effect.provide(testLayer({ claudeEndpoint: "http://other.test" }))),
  );

  it.effect.each([
    {
      name: "stores a named account on the instance's hub, waiting when asked",
      instanceId: "claude",
      account: "Spare@Example.com",
      choice: { sourceId: "hub", account: OTHER, stall: true, instanceId: "claude" },
    },
    {
      name: "waits by default on Claude",
      instanceId: "claude",
      omitStall: true,
      account: OTHER,
      choice: { sourceId: "hub", account: OTHER, stall: true, instanceId: "claude" },
    },
    {
      name: "never waits by default for a coordinator",
      instanceId: "claude",
      omitStall: true,
      coordinator: true,
      account: OTHER,
      choice: { sourceId: "hub", account: OTHER, stall: false, instanceId: "claude" },
    },
    {
      name: "refuses a coordinator that asks to wait",
      instanceId: "claude",
      coordinator: true,
      account: OTHER,
      error:
        "A priority thread never waits for an account. Omit waitWhenOut to start it there and leave it free to move.",
    },
    {
      name: "starts a Codex thread that names no wait",
      instanceId: "codex",
      codex: true,
      omitStall: true,
      account: "codex@example.com",
      choice: {
        sourceId: "hub",
        account: "account-4444444444444444",
        stall: false,
        instanceId: "codex",
      },
    },
    {
      name: "refuses an account the instance's hub does not list",
      instanceId: "claude",
      account: "someone@other-hub.test",
      error:
        'No account on the CLI Proxy hub of claude is named "someone@other-hub.test". Choose one of: work@example.com, spare@example.com (Pro), work@elsewhere.test.',
    },
    {
      name: "refuses an instance that does not route through a hub",
      instanceId: "codex",
      account: OTHER,
      error:
        "Provider instance codex does not route through one CLI Proxy quota router with several accounts, so it takes no account.",
    },
    {
      name: "refuses waiting on a Codex instance, whose holds T3 does not show",
      instanceId: "codex",
      codex: true,
      account: "codex@example.com",
      error:
        "waitWhenOut works only for Claude threads; codex would look hung while it waits. Omit waitWhenOut.",
    },
    {
      name: "stores a Codex account that falls back",
      instanceId: "codex",
      codex: true,
      stall: false,
      account: "codex@example.com",
      choice: {
        sourceId: "hub",
        account: "account-4444444444444444",
        stall: false,
        instanceId: "codex",
      },
    },
  ])("$name", ({ instanceId, account, choice, error, codex, stall, omitStall, coordinator }) =>
    Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      const result = yield* service
        .launchChoice({
          instanceId: instanceId as never,
          account,
          coordinator,
          ...(omitStall ? {} : { stall: stall ?? true }),
        })
        .pipe(Effect.result);
      if (error === undefined) expect(result).toEqual(Result.succeed(choice));
      else expect(Result.isFailure(result) && result.failure.detail).toBe(error);
    }).pipe(Effect.provide(testLayer({ codex: codex === true }))),
  );
});

describe("ThreadAccountService.routing", () => {
  it.effect("joins router controls to threads by native session and keeps unlisted choices", () =>
    Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      const routing = yield* service.routing({ sourceId: "hub" as never });
      expect(routing).toEqual({
        pins: [
          {
            account: OTHER,
            stall: true,
            active: true,
            expiresAt: "2026-11-20T00:00:00.000Z",
            thread: { id: "thread-1", title: "Pinned" },
            session: null,
          },
          { account: OWNER, stall: false, active: true, thread: null, session: "outside1" },
          {
            account: OWNER,
            stall: false,
            active: true,
            thread: { id: "thread-3", title: "Pinned elsewhere" },
            session: null,
          },
          {
            account: OWNER,
            stall: false,
            active: false,
            thread: { id: "thread-2", title: "Expired" },
            session: null,
          },
        ],
        held: [
          {
            account: OTHER,
            kind: "pin",
            reason: "no_room",
            releaseAt: "2026-11-14T12:30:00.000Z",
            resetAt: null,
            thread: { id: "thread-1", title: "Pinned" },
            session: null,
          },
          {
            account: OWNER,
            kind: "keep_warm",
            reason: "capped",
            runNow: true,
            releaseAt: "2026-11-14T12:30:00.000Z",
            resetAt: "2026-11-14T15:00:00.000Z",
            thread: { id: "thread-3", title: "Pinned elsewhere" },
            session: null,
          },
          {
            account: OWNER,
            kind: "keep_warm",
            accountSpent: true,
            releaseAt: "2026-11-14T12:30:00.000Z",
            resetAt: "2026-11-14T15:00:00.000Z",
            thread: null,
            session: "outside1",
          },
        ],
        releases: [
          {
            maxUsedPercent: 95,
            scope: "account",
            thread: { id: "thread-3", title: "Pinned elsewhere" },
            session: null,
          },
        ],
        margins: [
          {
            headroomScale: 0,
            expiresAt: "2026-11-14T13:00:00.000Z",
            actor: "T3 Code",
            thread: { id: "thread-3", title: "Pinned elsewhere" },
            session: null,
          },
        ],
        ends: [{ account: OTHER, endsAt: "2026-12-01T00:00:00.000Z" }],
      });
    }).pipe(
      Effect.provide(
        testLayer({
          control: {
            pins: [
              {
                session: "native-1",
                account: OTHER,
                stall: true,
                expires_at: "2026-11-20T00:00:00Z",
              },
              // Answered before the router first listed its accounts.
              { session: "outside1-session", account: LEGACY_OWNER },
              { session: "claude:native-3", account: OWNER },
            ],
            // A conversation's subagents each hold a request; the section shows the conversation once.
            held: [
              {
                session: "native-1",
                account: OTHER,
                kind: "pin",
                reason: "no_room",
                release_at: "2026-11-14T12:30:00Z",
              },
              {
                session: "native-1",
                account: OTHER,
                kind: "pin",
                release_at: "2026-11-14T12:31:00Z",
              },
              {
                session: "claude:native-3",
                account: OWNER,
                kind: "keep_warm",
                reason: "capped",
                release_at: "2026-11-14T12:30:00Z",
                reset_at: "2026-11-14T15:00:00Z",
                hold: { used: 0.96 },
              },
              {
                session: "outside1-session",
                account: OWNER,
                kind: "keep_warm",
                release_at: "2026-11-14T12:30:00Z",
                reset_at: "2026-11-14T15:00:00Z",
                hold: { used: 1 },
              },
            ],
            // Only a release still in force shows; a switch is not one.
            keep_warm_releases: [
              { session: "claude:native-3", permanent: true, max_used_percent: 95 },
              { session: "claude:native-1", switch: true, expires_at: "2099-01-01T00:00:00Z" },
              { session: "claude:native-1", expires_at: "1969-01-01T00:00:00Z" },
            ],
            margins: [
              {
                session: "native-3",
                headroom_scale: 0,
                expires_at: "2026-11-14T13:00:00Z",
                actor: "T3 Code",
              },
            ],
            ends: [{ account: LEGACY_OTHER, provider: "claude", ends_at: "2026-12-01T00:00:00Z" }],
          },
          knownSessions: [{ nativeId: "native-3", id: "thread-3", title: "Pinned elsewhere" }],
          storedThreads: [
            {
              id: "thread-1",
              title: "Pinned",
              modelSelection,
              accountChoice: { sourceId: "hub", account: OTHER, stall: true },
            },
            {
              id: "thread-2",
              title: "Expired",
              modelSelection,
              // Stored before the router renamed its accounts.
              accountChoice: { sourceId: "hub", account: LEGACY_OWNER, stall: false },
            },
          ],
          nativeIds: { "thread-1": "native-1", "thread-2": "native-2" },
          renamed: RENAMED,
        }),
      ),
    ),
  );
});

describe("ThreadAccountService stored aliases", () => {
  it.effect("gives stored choices the alias the router renamed theirs to", () => {
    const legacyChoice = {
      sourceId: "hub",
      account: LEGACY_OWNER,
      stall: true,
      instanceId: "claude",
    };
    const commands: OrchestrationV2ServerCommand[] = [];
    const settingsPatches: Array<unknown> = [];
    const dispatched = Deferred.makeUnsafe<void>();
    return Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      // Agents reading a choice the rename has not reached yet see the current alias.
      expect(yield* service.describeChoice(legacyChoice as never)).toEqual({
        account: OWNER,
        name: "work@example.com",
      });
      yield* Deferred.await(dispatched);
      // A choice under neither alias may name an account that returns, so it stays, and a pick
      // or wait setting changed after the read is not overwritten.
      expect(commands).toEqual([
        {
          type: "thread.account-choice.set",
          commandId: expect.stringMatching(/^thread-account-alias:thread-2:/),
          threadId: "thread-2",
          accountChoice: { sourceId: "hub", account: OWNER, stall: false, instanceId: "claude" },
          replaces: { ...legacyChoice, stall: false },
        },
      ]);
      expect(settingsPatches).toEqual([]);
    }).pipe(
      Effect.provide(
        testLayer({
          commands,
          dispatched,
          settingsPatches,
          renamed: RENAMED,
          choices: {
            "thread-0": { sourceId: "hub", account: OTHER, stall: false },
            "thread-2": { ...legacyChoice, stall: false },
          },
          storedThreads: [
            {
              id: "thread-0",
              accountChoice: { sourceId: "hub", account: LEGACY_OTHER, stall: false },
            },
            {
              id: "thread-1",
              accountChoice: { sourceId: "hub", account: ELSEWHERE, stall: false },
            },
            { id: "thread-2", accountChoice: legacyChoice },
          ],
        }),
      ),
    );
  });
});

describe("ThreadAccountService agent controls", () => {
  it.effect("sets a thread's margin on its native session for an hour by default", () => {
    const controls: Array<unknown> = [];
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const service = yield* ThreadAccountService.make;
      yield* service.margin({ threadId, headroomScale: 0 });
      const late = yield* service
        .margin({ threadId, headroomScale: 0.5, until: "2026-11-22T12:00:00.000Z" })
        .pipe(Effect.result);
      expect(controls).toEqual([
        {
          margin: {
            sessions: ["native-session"],
            headroomScale: 0,
            expiresAt: "2026-11-14T13:00:00.000Z",
            actor: "T3 Code",
          },
        },
      ]);
      expect(Result.isFailure(late)).toBe(true);
    }).pipe(Effect.provide(testLayer({ controls })));
  });

  it.effect("clears the margins of every session of a thread, for people and agents", () => {
    const controls: Array<{ readonly margin?: object }> = [];
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const service = yield* ThreadAccountService.make;
      yield* service.clearMargin({ sourceId: UsageLimitSourceId.make("hub"), threadId });
      yield* service.margin({ threadId, headroomScale: null });
      expect(controls).toHaveLength(2);
      for (const { margin } of controls) {
        expect(margin).toMatchObject({
          headroomScale: null,
          sessions: expect.arrayContaining(["native-session", "older-session"]),
        });
      }
    }).pipe(Effect.provide(testLayer({ controls })));
  });

  it.effect.each([
    { enabled: undefined, input: { account: OTHER }, redemptions: [] },
    { enabled: false, input: { instanceId: "claude" }, redemptions: [] },
    {
      enabled: true,
      input: { account: OTHER },
      redemptions: [{ sourceId: "hub", accountId: `${OTHER}.json`, creditId: `grant-${OTHER}` }],
    },
    { enabled: true, input: { instanceId: "claude" }, redemptions: [{ native: undefined }] },
  ])(
    "redeems a reset for an agent only when the setting is on ($enabled)",
    ({ enabled, input, redemptions }) => {
      const redeemed: Array<unknown> = [];
      return Effect.gen(function* () {
        const service = yield* ThreadAccountService.make;
        const result = yield* service.redeem(input as never).pipe(Effect.result);
        expect(redeemed).toEqual(redemptions);
        if (enabled) {
          expect(result).toEqual(Result.succeed({ outcome: "reset" }));
        } else {
          expect(Result.isFailure(result) && result.failure.detail).toContain(
            "Let agents redeem reset credits",
          );
        }
        const usage = yield* service.usage({});
        expect(usage.agentsCanRedeemResetCredits).toBe(enabled === true);
      }).pipe(
        Effect.provide(
          testLayer({
            redemptions: redeemed,
            settings: {
              usageLimitSources: {},
              ...(enabled === undefined ? {} : { agentsCanRedeemResetCredits: enabled }),
            },
          }),
        ),
      );
    },
  );
});

describe("ThreadAccountService.usage", () => {
  it.effect("summarizes routing by default and expands a selected source on request", () =>
    Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      const sourceId = UsageLimitSourceId.make("hub");
      const compact = yield* service.usage({});
      const detailed = yield* service.usage({ detail: true, sourceId });
      expect(compact.hubs.map((hub) => hub.sourceId)).toEqual(["hub", "codex-hub"]);
      const hub = compact.hubs.find((hub) => hub.sourceId === sourceId);
      expect(hub?.routingCounts).toMatchObject({ pins: 1 });
      expect(hub).not.toHaveProperty("routing");
      expect(detailed.hubs).toHaveLength(1);
      expect(detailed.hubs[0]?.routing?.pins).toMatchObject([{ active: true }]);
      expect(detailed.hubs[0]).not.toHaveProperty("routingCounts");
    }).pipe(
      Effect.provide(
        testLayer({
          separateCodexHub: true,
          control: {
            pins: [{ session: "external-session", account: OWNER }],
          },
        }),
      ),
    ),
  );

  it.effect("shows HTTP quota windows shortest first with the reading age", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const service = yield* ThreadAccountService.make;
      const usage = yield* service.usage({});
      expect(usage.hubs.find((hub) => hub.sourceId === "antigravity")).toMatchObject({
        accounts: [],
        quotaAccounts: [
          {
            id: "neon",
            label: "Neon",
            readAt: "2026-11-14T09:00:00.000Z",
            ageMinutes: 180,
            refreshable: true,
            windows: [
              { label: "Five hour", usedPercent: 15 },
              { label: "Weekly", usedPercent: 40 },
            ],
          },
        ],
      });
    }).pipe(
      Effect.provide(
        testLayer({
          quotaSource: {
            id: UsageLimitSourceId.make("antigravity"),
            kind: "http",
            label: "Antigravity",
            checkedAt: "2026-11-14T12:00:00.000Z",
            accounts: [],
            quotaAccounts: [
              {
                id: "neon",
                label: "Neon",
                readAt: "2026-11-14T09:00:00.000Z",
                refreshable: true,
                windows: [
                  { id: "weekly", kind: "weekly", label: "Weekly", usedPercent: 40 },
                  { id: "session", kind: "session", label: "Five hour", usedPercent: 15 },
                ],
              },
            ],
          } as unknown as UsageLimitSourceSnapshot,
        }),
      ),
    ),
  );
});

describe("ThreadAccountService.preview", () => {
  const selection = modelSelection as never;
  it.effect("reads the fork source owner without adopting warm or next routing", () => {
    const picks: Array<unknown> = [];
    const ownerRef: { current: string | null } = { current: null };
    return Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      expect(yield* service.forkSourceOwner(selection, "copied-session")).toBeNull();
      ownerRef.current = OTHER;
      expect(yield* service.forkSourceOwner(selection, "copied-session")).toBe(OTHER);
      expect(picks).toMatchObject([
        { session: "copied-session", model: modelSelection.model },
        { session: "copied-session", model: modelSelection.model },
      ]);
    }).pipe(Effect.provide(testLayer({ picks, ownerRef })));
  });

  it.effect("shares one router read per session, model and kind until it ages out", () => {
    const picks: Array<unknown> = [];
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const service = yield* ThreadAccountService.make;
      const next = { threadId, modelSelection: selection, kind: "next" as const };
      const first = yield* service.preview(next);
      // The chip's state shares the preview's read.
      yield* service.state({ threadId, modelSelection: selection });
      yield* service.preview(next);
      const compaction = yield* service.preview({ ...next, kind: "compaction" });
      expect(picks).toHaveLength(2);
      yield* service.preview({ ...next, fresh: true });
      expect(picks).toHaveLength(3);
      yield* TestClock.adjust("5 seconds");
      yield* service.preview(next);
      expect(picks).toHaveLength(4);
      // A margin moves the route, so the chip's next read asks the router again.
      yield* service.margin({ threadId, headroomScale: 0 });
      yield* service.preview(next);
      expect(picks).toHaveLength(5);
      expect(picks[0]).toEqual({
        provider: "claude",
        model: "claude-sonnet-5-5",
        session: "native-session",
        keepWarm: true,
      });
      expect(first).toEqual({
        account: OWNER,
        current: OWNER,
        basis: "warm",
        approximate: false,
        switchBelowContextTokens: null,
      });
      expect(compaction).toMatchObject({ account: OTHER, approximate: false });
      const usage = yield* service.usage({ threadId });
      expect(usage.thread).toMatchObject({
        current: "work@example.com",
        next: "work@example.com",
        basis: "warm",
        afterCompaction: "spare@example.com (Pro)",
      });
      expect(usage.hubs[0]?.accounts.map((account) => account.account)).toEqual([
        "work@example.com",
        "spare@example.com (Pro)",
        "work@elsewhere.test",
      ]);
      // Router aliases are internal ids; agents read emails and plans.
      expect(JSON.stringify(usage)).not.toMatch(/account-[0-9a-f]{16}/);
    }).pipe(Effect.provide(testLayer({ picks })));
  });

  it.effect("marks a compaction preview approximate when the router ignores the kind", () =>
    Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      const compaction = yield* service.preview({
        threadId,
        modelSelection: selection,
        kind: "compaction",
      });
      expect(compaction).toMatchObject({ approximate: true });
      const next = yield* service.preview({ threadId, modelSelection: selection, kind: "next" });
      expect(next).toMatchObject({ approximate: false });
      const usage = yield* service.usage({ threadId });
      expect(usage.thread && "afterCompaction" in usage.thread).toBe(false);
    }).pipe(Effect.provide(testLayer({ oldRouter: true }))),
  );
});

describe("ThreadAccountService.serving", () => {
  const spare = "spare@example.com (Pro)";
  it.effect.each([
    {
      name: "the owner once output arrived",
      router: { owner: OTHER, current: null },
      ask: { evidence: "started", requested: "spare@example.com" },
      expected: { serving: spare, requested: spare },
    },
    {
      name: "another account than the one asked for",
      router: { owner: OTHER },
      ask: { evidence: "started", requested: "work@example.com" },
      expected: { serving: spare, requested: "work@example.com", other: true },
    },
    {
      name: "no owner as proof that a response completed",
      router: { owner: OTHER, current: null },
      ask: { evidence: "response" },
      expected: { serving: null },
    },
    {
      name: "the account of a completed response",
      router: {},
      ask: { evidence: "started" },
      expected: { serving: "work@example.com" },
    },
    {
      name: "a held thread's account without asking the router",
      router: { owner: OWNER },
      ask: { evidence: "none", requested: "spare", heldOn: "work@example.com" },
      expected: {
        serving: null,
        requested: spare,
        waitingFor: "work@example.com",
        other: true,
      },
      reads: 0,
    },
    {
      name: "a quota wait on the account it is pinned to",
      router: { current: null, blockedUntil: "2026-11-14T17:00:00.000Z" },
      ask: { evidence: "none", requested: "work@example.com" },
      expected: {
        serving: null,
        requested: "work@example.com",
        waitingFor: "work@example.com",
        forecast: true,
        until: "2026-11-14T17:00:00.000Z",
      },
    },
    {
      name: "no wait for a started thread whose next request has no room",
      router: { current: null, blockedUntil: "2026-11-14T17:00:00.000Z" },
      ask: { evidence: "started", requested: "work@example.com" },
      expected: { serving: null, requested: "work@example.com" },
    },
    {
      name: "a hold on an alias T3 cannot place as unknown, not as another account",
      router: {},
      ask: { evidence: "none", requested: "work@example.com", heldOn: "account-9999999999999999" },
      expected: { serving: null, requested: "work@example.com" },
      reads: 0,
    },
    {
      name: "another account when the one asked for left the hub",
      router: { owner: OTHER },
      ask: { evidence: "started", requested: "gone@example.com (Max)" },
      expected: { serving: spare, requested: "gone@example.com (Max)", other: true },
    },
    {
      name: "a hold on the account asked for after it left the hub",
      router: {},
      ask: { evidence: "none", requested: "gone@example.com (Max)", heldOn: "gone@example.com" },
      expected: {
        serving: null,
        requested: "gone@example.com (Max)",
        waitingFor: "gone@example.com",
      },
      reads: 0,
    },
    {
      name: "the only account left as another one than asked for",
      router: { soleAccount: true },
      ask: { evidence: "started", requested: "gone@example.com" },
      expected: { serving: "work@example.com", requested: "gone@example.com", other: true },
      reads: 0,
    },
    {
      name: "the only account left as unknown before the start",
      router: { soleAccount: true },
      ask: { evidence: "none", requested: "gone@example.com" },
      expected: { serving: null, requested: "gone@example.com" },
      reads: 0,
    },
    {
      name: "that Codex threads have no recorded account",
      router: { codex: true },
      ask: { evidence: "started", requested: "codex2@example.com" },
      expected: { serving: null, requested: "codex2@example.com", untracked: true },
      reads: 0,
    },
  ] as const)("reports $name", ({ router, ask, expected, ...rest }) => {
    const picks: Array<unknown> = [];
    return Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      expect(yield* service.serving({ threadId, ...ask })).toEqual(expected);
      expect(picks).toHaveLength("reads" in rest ? rest.reads : 1);
    }).pipe(Effect.provide(testLayer({ ...router, picks })));
  });

  it.effect("learns the router's aliases when it names an account T3 cannot place", () => {
    const renamed: Record<string, string> = {};
    const current = "account-9999999999999999";
    return Effect.gen(function* () {
      const service = yield* ThreadAccountService.make;
      expect(yield* service.serving({ threadId, evidence: "response" })).toEqual({
        serving: "work@example.com",
      });
    }).pipe(
      Effect.provide(
        testLayer({ current, renamed, onControl: () => void (renamed[OWNER] = current) }),
      ),
    );
  });
});

it.each([
  ["max@example.com (Max 5x)", "max@example.com (Max 20x)", ["max@example.com (Max 20x)"], true],
  ["max", "max@example.com (Max 5x)", ["max@example.com (Max 5x)"], true],
  // Two accounts under one email: the one asked for is still listed beside the other.
  [
    "max@example.com (Max 5x)",
    "max@example.com (Team)",
    ["max@example.com (Max 5x)", "max@example.com (Team)"],
    false,
  ],
  ["max@example.com", "pro@example.com (Pro)", ["pro@example.com (Pro)"], false],
])("matches the asked account %s against %s", (asked, name, listed, same) => {
  expect(ThreadAccountService.isAskedAccount(asked, name, listed)).toBe(same);
});

describe("accountNamesIn", () => {
  it("names a hub's accounts by email and plan, adding what tells clashing ones apart", () => {
    const account = (routerAlias: string, driver: string, email?: string, plan?: string) =>
      ({ routerAlias, driver, email, plan }) as never;
    const accounts = [
      account(OWNER, "claudeAgent", "me@example.com", "Pro"),
      account(OTHER, "codex", "ME@example.com", "Pro"),
      account(ELSEWHERE, "claudeAgent", "solo@example.com"),
      account("account-4444444444444444", "claudeAgent"),
      account("account-5555555555555555", "codex", "twin@example.com", "Plus"),
      account("account-6666666666666666", "codex", "twin@example.com", "Plus"),
    ];
    expect(accounts.map(ThreadAccountService.accountNamesIn(accounts))).toEqual([
      "me@example.com (Pro, Claude)",
      "ME@example.com (Pro, Codex)",
      "solo@example.com",
      "account-4444444444444444",
      "account-5555555555555555",
      "account-6666666666666666",
    ]);
  });
});

it.effect("summarizes a direct login only once but keeps both sources in detail", () =>
  Effect.gen(function* () {
    const service = yield* ThreadAccountService.make;
    expect((yield* service.usage({})).native).toHaveLength(0);
    expect((yield* service.usage({ detail: true })).native).toHaveLength(1);
  }).pipe(Effect.provide(testLayer({ nativeCopy: true }))),
);
