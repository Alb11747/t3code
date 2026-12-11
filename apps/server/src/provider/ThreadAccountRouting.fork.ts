import {
  accountChoiceVersionMs,
  CommandId,
  MessageId,
  providerBehindHub,
  threadAccountChoiceFor,
  threadAccountChoiceResumesAt,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2TurnItem,
  type ProviderThreadId,
  ThreadAccountError,
  ThreadId,
  type UsageLimitSourceId,
  threadAccountChoiceStalls,
} from "@t3tools/contracts";
import { instanceAccountHub } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import type { EventSinkV2Shape } from "../orchestration-v2/EventSink.ts";
import { routerProviderOf } from "../usage/cliproxyApi.ts";
import { isIgnoredOverride } from "../usage/routerAccountChoice.fork.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";
import type { RouterAccount } from "./RouterAccountHeaders.fork.ts";

// The router rejects pins that expire more than seven days ahead.
const CONTROL_LIFETIME_MS = 7 * 24 * 60 * 60 * 1000 - 60 * 60 * 1000;
// Turn starts share a few effect-worker slots, so a dead hub must not hold them; a missed renewal
// only lets the week-long pin run a little closer to expiry.
const TURN_PIN_TIMEOUT = "3 seconds";
// Each pin restarts the router's hold on the session and labels it cold, so a turn re-sends an
// unchanged pin only once it is this close to expiring (Dec 9: a busy thread re-pinned every turn).
const PIN_RENEW_BEFORE_MS = 24 * 60 * 60 * 1000;
// Applying a move reads the router's pick, pins and records the choice: a few hub round trips.
const MOVE_TIMEOUT = "10 seconds";

export const controlExpiry = (now: DateTime.Utc) =>
  DateTime.formatIso(DateTime.add(now, { milliseconds: CONTROL_LIFETIME_MS }));

/**
 * Whether a turn must drop thinking that an account move left in the conversation: Claude resends
 * the old account's thinking blocks with every request until a compaction replaces the history.
 * Only a compaction of this provider thread counts; another provider's compaction leaves it intact.
 */
export function accountMoveDropsThinking(
  accountMovedAt: string | null | undefined,
  compactions: ReadonlyArray<OrchestrationV2TurnItem>,
  providerThreadId: ProviderThreadId,
): boolean {
  if (!accountMovedAt) return false;
  const movedAt = Date.parse(accountMovedAt);
  return !compactions.some(
    (item) =>
      item.type === "compaction" &&
      item.providerThreadId === providerThreadId &&
      item.status === "completed" &&
      item.completedAt !== null &&
      DateTime.toEpochMillis(item.completedAt) > movedAt,
  );
}

/**
 * Where an account move's own compaction stands: `live` while its run is still to run or running,
 * `compacted` once that run completed a compaction, and `ended` when it ended without one (failed,
 * interrupted, skipped, or cancelled from the queue).
 */
export type MoveCompactionState = "live" | "compacted" | "ended";

const MOVE_COMPACTION_PREFIX = "account-move-compact:";
/** The `/compact` an account move queues. */
export const accountMoveCompactionMessageId = (threadId: ThreadId, at: number) =>
  MessageId.make(`${MOVE_COMPACTION_PREFIX}${threadId}:${at}`);
/**
 * Whether a message is an account move's `/compact`, whose turn runs warm-only. Read from the
 * persisted message id, so a restart or a dropped move cannot turn it into a cold compaction.
 */
export const isAccountMoveCompaction = (messageId: string) =>
  messageId.startsWith(MOVE_COMPACTION_PREFIX);

/**
 * The conversation's latest token usage, which carries Claude's reported cache expiry. A turn
 * whose request never got an answer, such as one stopped while the router held it, reports none
 * and must not hide the reading before it.
 */
export const latestTokenUsage = <
  Turn extends {
    readonly providerThreadId: string;
    readonly tokenUsage?: { readonly updatedAt: string } | undefined;
  },
>(
  turns: ReadonlyArray<Turn>,
  providerThreadId: string,
): NonNullable<Turn["tokenUsage"]> | undefined =>
  turns
    .filter((turn) => turn.providerThreadId === providerThreadId)
    .flatMap((turn): Array<NonNullable<Turn["tokenUsage"]>> =>
      turn.tokenUsage == null ? [] : [turn.tokenUsage],
    )
    .toSorted((left, right) => Date.parse(right.updatedAt) - Date.parse(left.updatedAt))[0];

/** An account move waiting for the compaction it queued; see `deferMove`. */
export interface DeferredAccountMove {
  readonly threadId: ThreadId;
  /** The conversation the move compacts; a turn on another one drops the move. */
  readonly providerThreadId: ProviderThreadId;
  readonly session: string;
  /** The `/compact` message the move queued; a later move reuses it while it is still to run. */
  readonly compactionMessageId: MessageId;
  /** False until the compaction's dispatch committed, before which it has no run to read. */
  readonly dispatched: boolean;
  /** For reads: the account's name and its wait-when-out setting. */
  readonly account: string;
  readonly waitWhenOut: boolean;
  readonly compaction: Effect.Effect<MoveCompactionState>;
  /**
   * Pins and records the new account; whether the conversation then carries thinking the old
   * account signed, read when it applies since the turn's model may differ from the deferring one.
   */
  readonly apply: Effect.Effect<boolean, ThreadAccountError | AccountMoveRetryable>;
}

/**
 * A deferred move's apply that can succeed later: a hub or router call failed. A
 * `ThreadAccountError` instead means the move itself is invalid now, so it is dropped.
 */
export class AccountMoveRetryable extends Schema.TaggedError<
  AccountMoveRetryable,
  { readonly brand: unique symbol }
>()("AccountMoveRetryable", { cause: Schema.optional(Schema.Defect()) }) {}

export const accountMoveCommandId = (threadId: ThreadId, movedAt: number) =>
  CommandId.make(`thread-account:${threadId}:${movedAt}`);

export const readLegacyAccountMove = (
  thread: Pick<OrchestrationV2AppThread, "id" | "accountMovedAt">,
  providerThread: Pick<OrchestrationV2ProviderThread, "id" | "nativeThreadRef">,
  attempts: ReadonlyArray<
    Pick<
      OrchestrationV2RunAttempt,
      "providerThreadId" | "providerInstanceId" | "nativeThreadId" | "startedAt"
    >
  >,
  readByCommandId: EventSinkV2Shape["readByCommandId"],
): Effect.Effect<string | undefined> => {
  const movedAt = thread.accountMovedAt;
  const nativeId = providerThread.nativeThreadRef?.nativeId;
  if (movedAt == null || nativeId == null) return Effect.undefined;
  const timestamp = Date.parse(movedAt);
  const historical = attempts.flatMap((attempt) => {
    if (attempt.startedAt === null) return [];
    const startedAt = DateTime.toEpochMillis(attempt.startedAt);
    return startedAt <= timestamp ? [{ ...attempt, startedAt }] : [];
  });
  const latest = historical.reduce<(typeof historical)[number] | undefined>((latest, attempt) => {
    if (attempt.providerThreadId !== providerThread.id) return latest;
    return latest === undefined || attempt.startedAt > latest.startedAt ? attempt : latest;
  }, undefined);
  if (latest?.nativeThreadId !== nativeId) return Effect.undefined;
  // An older event has no native ID. Use the then-active session only when the attempt history
  // confirms it and the selected instance did not also have a separate conversation to pin.
  return readByCommandId({ commandId: accountMoveCommandId(thread.id, timestamp) }).pipe(
    Stream.filter(({ event }) => {
      if (
        event.type !== "thread.metadata-updated" ||
        event.threadId !== thread.id ||
        event.payload.accountMovedAt !== movedAt ||
        event.payload.activeProviderThreadId !== providerThread.id
      )
        return false;
      const instance = event.payload.accountChoice?.instanceId;
      return (
        instance !== undefined &&
        (instance === latest.providerInstanceId ||
          !historical.some(
            (attempt) =>
              attempt.providerInstanceId === instance &&
              attempt.providerThreadId !== providerThread.id,
          ))
      );
    }),
    Stream.runHead,
    Effect.map((event) => (Option.isSome(event) ? movedAt : undefined)),
    Effect.catch((cause) =>
      Effect.logWarning("Could not read a legacy account move.", {
        threadId: thread.id,
        cause,
      }).pipe(Effect.as(undefined)),
    ),
  );
};

export class RouterStallPinError extends Schema.TaggedError<
  RouterStallPinError,
  { readonly brand: unique symbol }
>()("RouterStallPinError", { threadId: ThreadId, cause: Schema.optional(Schema.Defect()) }) {
  override get message(): string {
    return "The quota router could not confirm the waiting account pin. Retry the turn or choose Automatic in the thread’s account picker.";
  }
}

export const isRouterStallPinError = Schema.is(RouterStallPinError);
const isThreadAccountError = Schema.is(ThreadAccountError);

interface PrepareTurnInput<E> {
  readonly appThread: OrchestrationV2AppThread;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly stallOnly?: true;
  readonly loadLegacyAccountMove?: Effect.Effect<string | undefined>;
  readonly loadCompactions: Effect.Effect<ReadonlyArray<OrchestrationV2TurnItem>, E>;
}

/** The provider thread fields that place a thread's requests on a router hub. */
export type RoutedProviderThread = Pick<
  OrchestrationV2ProviderThread,
  "providerInstanceId" | "driver" | "nativeThreadRef"
>;

/** What writing a thread's account-choice override did. */
export type OverrideOutcome =
  /** `legacy`: the router lacks `account_choice`, so pins apply; `owed`: retried at turn start. */
  | { readonly kind: "legacy" | "none" | "owed" }
  /** `moved` is false while a deliberate switch is still pending on the router. */
  | { readonly kind: "sent"; readonly moved: boolean }
  /** The router holds a newer version another client set. */
  | { readonly kind: "superseded"; readonly version: number };

export interface OverrideInput {
  readonly appThread: Pick<OrchestrationV2AppThread, "id" | "accountChoice" | "accountChoiceAt">;
  readonly providerThread: RoutedProviderThread;
  /** A deliberate switch to another account: the router moves the thread, warm cache or cold. */
  readonly move: boolean;
}

/** Router pins that going back to Automatic could not remove. */
export interface OwedUnpin {
  readonly sourceId: UsageLimitSourceId;
  readonly sessions: ReadonlyArray<string>;
}

/** Fork: renews a thread's quota-router account choice when a turn starts. */
export class ThreadAccountRouting extends Context.Reference<{
  /** Pins the thread's chosen account; returns whether the turn must drop moved thinking. */
  readonly prepareTurn: <E>(
    input: PrepareTurnInput<E>,
  ) => Effect.Effect<boolean, RouterStallPinError>;
  /** Whether the latest turn could not pin a choice that waits for its account. */
  readonly pinFailed: (threadId: ThreadId) => Effect.Effect<boolean>;
  /**
   * Holds an account move until its warm-only compaction completes, then applies it at the next
   * turn start, so the new account writes only the compacted context. Replaces an earlier pending
   * move but keeps its dispatch state for the same compaction. In memory: a restart drops the move.
   */
  readonly deferMove: (move: DeferredAccountMove) => Effect.Effect<void>;
  /** Marks the pending move queuing that compaction as dispatched, if it still is the thread's. */
  readonly markDispatched: (
    threadId: ThreadId,
    compactionMessageId: MessageId,
  ) => Effect.Effect<void>;
  /** Drops the thread's pending move if it still waits on that compaction. */
  readonly cancelMove: (threadId: ThreadId, compactionMessageId: MessageId) => Effect.Effect<void>;
  readonly pendingMove: (threadId: ThreadId) => Effect.Effect<DeferredAccountMove | undefined>;
  /**
   * Replaces the thread's unpins still owed to the router, which each turn start retries until
   * control answers; an empty list clears them. In memory: a pin only holds requests its thread
   * sends, so only this process's turns need it gone, and a restart leaves the warning shown.
   */
  readonly oweUnpin: (threadId: ThreadId, owed: ReadonlyArray<OwedUnpin>) => Effect.Effect<void>;
  /** Makes the next turn send the thread's pin again; call when the pin changes elsewhere. */
  readonly forgetPin: (threadId: ThreadId) => Effect.Effect<void>;
  /**
   * The runtime-policy value a provider process sends as account headers; undefined when the
   * provider instance is behind no router hub (no headers at all).
   */
  readonly routerAccountFor: (
    appThread: Pick<OrchestrationV2AppThread, "id" | "accountChoice" | "accountChoiceAt">,
    providerThread: Pick<OrchestrationV2ProviderThread, "providerInstanceId" | "driver">,
  ) => Effect.Effect<RouterAccount | undefined>;
  /**
   * Writes the thread's stored choice to its hub router as a temporary override, so a running
   * process whose headers predate the change follows it at once. A failure is owed: each turn
   * start retries it. Call after the choice is saved, with the saved thread.
   */
  readonly sendOverride: (input: OverrideInput) => Effect.Effect<OverrideOutcome>;
  /** The newest version the router reported for the thread from another client, if newer. */
  readonly supersededVersion: (
    appThread: Pick<OrchestrationV2AppThread, "id" | "accountChoiceAt">,
    providerThread: RoutedProviderThread,
  ) => Effect.Effect<number | undefined>;
}>("t3/provider/ThreadAccountRouting", {
  defaultValue: () => ({
    routerAccountFor: () => Effect.undefined,
    sendOverride: () => Effect.succeed({ kind: "none" as const }),
    supersededVersion: () => Effect.undefined,
    prepareTurn: () => Effect.succeed(false),
    pinFailed: () => Effect.succeed(false),
    deferMove: () => Effect.void,
    markDispatched: () => Effect.void,
    cancelMove: () => Effect.void,
    pendingMove: () => Effect.undefined,
    oweUnpin: () => Effect.void,
    forgetPin: () => Effect.void,
  }),
}) {}

/** @public */
export const make = Effect.gen(function* () {
  const sources = yield* UsageLimitSources.UsageLimitSources;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  // In memory: a failed pin only matters until the next turn start pins again.
  const failedWaitingPins = new Set<ThreadId>();
  const pendingMoves = new Map<ThreadId, DeferredAccountMove>();
  const owedUnpins = new Map<ThreadId, ReadonlyArray<OwedUnpin>>();
  // The last pin each thread's turn start confirmed. In memory: after a restart the first turn
  // pins again, and any change of account, stall, move or session sends a new pin. A pin removed
  // outside T3 (AgentBridge, proxy_control) is not detected until it nears expiry.
  const confirmedPins = new Map<ThreadId, { readonly key: string; readonly expiresAtMs: number }>();
  // Account-choice overrides a write could not deliver, by thread; each turn start retries with the
  // thread's choice then. `move` keeps a deliberate switch's intent for the retry. In memory: after
  // a restart every provider process starts with headers that carry the choice.
  const owedOverrides = new Map<ThreadId, { readonly move: boolean; readonly version: number }>();
  // Versions the router answered `ignored: "older"` with, by thread: another client set them.
  const ignoredVersions = new Map<ThreadId, number>();

  // The hub a provider instance's requests go through, with its router's account-choice state.
  // A server that has not read its hubs yet waits briefly for that first read.
  const routedHub = Effect.fn("ThreadAccountRouting.routedHub")(function* (
    providerInstanceId: string,
    awaitFirstRead = true,
  ) {
    const provider = (yield* providers.getProviders).find(
      (candidate) => candidate.instanceId === providerInstanceId,
    );
    if (provider === undefined || !providerBehindHub(provider)) return null;
    let snapshots = yield* sources.current;
    if (snapshots.length === 0 && awaitFirstRead) {
      yield* sources.firstRefreshDone.pipe(Effect.timeoutOption(TURN_PIN_TIMEOUT));
      snapshots = yield* sources.current;
    }
    const source = instanceAccountHub(provider, snapshots);
    if (!source) return null;
    return { sourceId: source.id, state: yield* sources.routerChoices(source.id) };
  });

  const routerAccountFor = Effect.fn("ThreadAccountRouting.routerAccountFor")(function* (
    appThread: Pick<OrchestrationV2AppThread, "id" | "accountChoice" | "accountChoiceAt">,
    providerThread: Pick<OrchestrationV2ProviderThread, "providerInstanceId" | "driver">,
  ): Effect.fn.Return<RouterAccount | undefined> {
    const routerProvider = routerProviderOf(providerThread.driver);
    if (!routerProvider) return undefined;
    const hub = yield* routedHub(providerThread.providerInstanceId);
    if (hub === null) return undefined;
    const version =
      appThread.accountChoiceAt == null
        ? undefined
        : accountChoiceVersionMs(appThread.accountChoiceAt);
    const choice = threadAccountChoiceFor(
      appThread.accountChoice,
      providerThread.providerInstanceId,
    );
    // A choice for another hub routes this one automatically.
    if (!choice || choice.sourceId !== hub.sourceId) {
      return {
        threadId: appThread.id,
        ...(version === undefined ? {} : { version }),
      } satisfies RouterAccount;
    }
    const wait =
      routerProvider === "claude" &&
      threadAccountChoiceStalls(choice, yield* Clock.currentTimeMillis);
    const resumesAt = threadAccountChoiceResumesAt(choice);
    // Without the router's support a stopped wait stays a fallback in a running process; the next
    // process start (or choice) reads the stored choice again and waits once its time passed.
    const waitAfter =
      !wait &&
      routerProvider === "claude" &&
      resumesAt !== null &&
      hub.state?.capability?.wait_after === true
        ? resumesAt
        : undefined;
    return {
      threadId: appThread.id,
      account: (yield* sources.routerAlias(hub.sourceId))(choice.account),
      wait,
      ...(waitAfter === undefined ? {} : { waitAfter }),
      // Choices stored before versions existed count as version 0.
      version: version ?? 0,
    } satisfies RouterAccount;
  });

  const writeOverride = Effect.fn("ThreadAccountRouting.writeOverride")(function* (
    input: OverrideInput,
  ) {
    const session = input.providerThread.nativeThreadRef?.nativeId;
    const own = accountChoiceVersionMs(input.appThread.accountChoiceAt);
    if (!session || !routerProviderOf(input.providerThread.driver)) {
      return { outcome: { kind: "none" } as const, sent: own };
    }
    const hub = yield* routedHub(input.providerThread.providerInstanceId);
    if (hub === null) return { outcome: { kind: "none" } as const, sent: own };
    const capability = hub.state?.capability;
    if (!capability) return { outcome: { kind: "legacy" } as const, sent: own };
    const config = yield* sources.hub(hub.sourceId);
    if (config === null) return yield* Effect.fail("Router control is unavailable.");
    const routed = yield* routerAccountFor(input.appThread, input.providerThread);
    const account = routed?.account;
    // Only a switch to an account moves; Automatic leaves placement to the router.
    const move = input.move && account !== undefined;
    const reply = yield* sources.accountChoice(hub.sourceId, config, {
      threadId: input.appThread.id,
      session,
      account: account ?? null,
      wait: routed?.wait === true,
      waitAfter: routed?.waitAfter,
      version: routed?.version ?? 0,
      move,
    });
    const sent = routed?.version ?? 0;
    if (isIgnoredOverride(reply)) {
      ignoredVersions.set(input.appThread.id, reply.version);
      return { outcome: { kind: "superseded", version: reply.version } as const, sent };
    }
    ignoredVersions.delete(input.appThread.id);
    const rename = yield* sources.routerAlias(hub.sourceId);
    // A router without `move` keeps a warm thread where it is, so the switch stays pending until
    // the router reports the new account.
    const moved =
      !move ||
      (capability.move === true && (reply.current == null || rename(reply.current) === account));
    return { outcome: { kind: "sent", moved } as const, sent };
  });

  const sendOverride = (input: OverrideInput): Effect.Effect<OverrideOutcome> => {
    const threadId = input.appThread.id;
    return writeOverride(input).pipe(
      Effect.timeout(TURN_PIN_TIMEOUT),
      // A slow write of an older version must not settle a newer change's debt.
      Effect.map(({ outcome, sent }) => {
        const owed = owedOverrides.get(threadId);
        if (owed !== undefined && owed.version <= sent) owedOverrides.delete(threadId);
        return outcome;
      }),
      Effect.catchCause((cause) =>
        Effect.logWarning("Could not send the thread's account choice to the quota router.", {
          threadId,
          cause,
        }).pipe(
          Effect.andThen(
            Effect.sync(() => {
              const owed = owedOverrides.get(threadId);
              owedOverrides.set(threadId, {
                move: input.move || owed?.move === true,
                version: Math.max(
                  owed?.version ?? 0,
                  accountChoiceVersionMs(input.appThread.accountChoiceAt),
                ),
              });
            }),
          ),
          Effect.as({ kind: "owed" } as const),
        ),
      ),
    );
  };

  const supersededVersion = Effect.fn("ThreadAccountRouting.supersededVersion")(function* (
    appThread: Pick<OrchestrationV2AppThread, "id" | "accountChoiceAt">,
    providerThread: RoutedProviderThread,
  ) {
    const own = accountChoiceVersionMs(appThread.accountChoiceAt);
    const session = providerThread.nativeThreadRef?.nativeId;
    const hub = yield* routedHub(providerThread.providerInstanceId);
    const listed = (hub?.state?.overrides ?? [])
      .filter(
        (entry) =>
          entry.thread_id === appThread.id && (session == null || entry.session_id === session),
      )
      .map((entry) => entry.version);
    const newest = Math.max(ignoredVersions.get(appThread.id) ?? 0, ...listed);
    return newest > own ? newest : undefined;
  });

  // A pin left behind by going back to Automatic keeps the thread waiting on its old account, so
  // each turn retries it; a hub that still does not answer costs the turn at most the pin timeout.
  const settleOwedUnpins = Effect.fn("ThreadAccountRouting.settleOwedUnpins")(function* (
    threadId: ThreadId,
    // A choice's own pin replaces the old one on that source.
    chosenSource: UsageLimitSourceId | undefined,
  ) {
    const owed = owedUnpins.get(threadId);
    if (owed === undefined) return;
    const still = yield* Effect.forEach(
      owed,
      (entry) =>
        entry.sourceId === chosenSource
          ? Effect.succeed([])
          : Effect.gen(function* () {
              // A router that cut over to account choices holds no pins to remove.
              if ((yield* sources.routerChoices(entry.sourceId))?.capability) return [];
              const hub = yield* sources.hub(entry.sourceId);
              if (hub === null) return yield* Effect.fail("Router control is unavailable.");
              yield* sources.unpin(hub, entry.sessions, threadId);
              yield* Effect.logInfo("Removed a router pin left from going back to Automatic.", {
                threadId,
                sourceId: entry.sourceId,
              });
              return [];
            }).pipe(
              Effect.timeout(TURN_PIN_TIMEOUT),
              Effect.catchCause((cause) =>
                Effect.logWarning("Could not remove a router pin this thread no longer uses.", {
                  threadId,
                  sourceId: entry.sourceId,
                  cause,
                }).pipe(Effect.as([entry])),
              ),
            ),
      { concurrency: "unbounded" },
    ).pipe(Effect.map((entries) => entries.flat()));
    // A choice saved meanwhile settled the debt itself.
    if (owedUnpins.get(threadId) !== owed) return;
    if (still.length === 0) owedUnpins.delete(threadId);
    else owedUnpins.set(threadId, still);
  });

  // Applies a pending move once its own compaction completed; null unless it pinned the new account,
  // else whether that turn drops the old account's thinking.
  const applyPendingMove = Effect.fn("ThreadAccountRouting.applyPendingMove")(function* (
    threadId: ThreadId,
    providerThread: OrchestrationV2ProviderThread,
  ) {
    const pending = pendingMoves.get(threadId);
    if (pending === undefined || !pending.dispatched) return null;
    const conversation = providerThread.nativeThreadRef?.nativeId;
    // A move whose compaction is still to run waits, whatever conversation this turn is in.
    const state = yield* pending.compaction;
    if (state === "live") return null;
    // A move replaced meanwhile is the newer move's to settle.
    if (pendingMoves.get(threadId) !== pending) return null;
    if (providerThread.id !== pending.providerThreadId || conversation !== pending.session) {
      // Its confirmation named one conversation; a turn in another drops it rather than
      // dropping that conversation's thinking unasked.
      pendingMoves.delete(threadId);
      yield* Effect.logWarning("Dropped an account move made for another conversation.", {
        threadId,
        account: pending.account,
      });
      return null;
    }
    // A confirmed switch always goes through: without its compaction it moves the whole context,
    // dropping the old account's thinking (a cold rewrite), rather than staying put.
    if (state === "ended") {
      yield* Effect.logWarning(
        "An account move's compaction did not complete; moving with the full context.",
        { threadId, account: pending.account },
      );
    }
    // A hub or router failure keeps the move pending, so each turn start retries it until the
    // router confirms; a move that is no longer valid (`ThreadAccountError`) is dropped.
    const applied = yield* pending.apply.pipe(
      Effect.timeout(MOVE_TIMEOUT),
      Effect.map((drops) => ({ drops }) as const),
      Effect.catchCause((cause) =>
        Effect.gen(function* () {
          const invalid = Cause.findErrorOption(cause).pipe(
            Option.exists((error) => isThreadAccountError(error)),
          );
          yield* Effect.logWarning(
            invalid
              ? "Dropped an account move that no longer applies."
              : "Could not apply the account move; the next turn retries it.",
            { threadId, account: pending.account, cause },
          );
          if (invalid && pendingMoves.get(threadId) === pending) pendingMoves.delete(threadId);
          return null;
        }),
      ),
    );
    if (applied === null) return null;
    if (pendingMoves.get(threadId) === pending) pendingMoves.delete(threadId);
    return applied.drops;
  });

  const prepareTurn = Effect.fn("ThreadAccountRouting.prepareTurn")(function* <E>(
    input: PrepareTurnInput<E>,
  ) {
    yield* settleOwedUnpins(
      input.appThread.id,
      threadAccountChoiceFor(input.appThread.accountChoice, input.providerThread.providerInstanceId)
        ?.sourceId,
    );
    // The move pinned and recorded the new account itself; this turn's thread record predates it.
    // Like any move's next turn, it drops thinking the old account signed, if it had an owner.
    const moved = input.stallOnly
      ? null
      : yield* applyPendingMove(input.appThread.id, input.providerThread);
    const choice = threadAccountChoiceFor(
      input.appThread.accountChoice,
      input.providerThread.providerInstanceId,
    );
    const session = input.providerThread.nativeThreadRef?.nativeId;
    const moves = input.appThread.accountMovedAtByProviderThread;
    const conversation = input.providerThread.id;
    const sessionMoves =
      moves !== undefined && Object.hasOwn(moves, conversation) ? moves[conversation] : undefined;
    const movedAt =
      session != null && sessionMoves !== undefined && Object.hasOwn(sessionMoves, session)
        ? sessionMoves[session]
        : yield* input.loadLegacyAccountMove ?? Effect.undefined;
    const drops =
      movedAt != null &&
      accountMoveDropsThinking(
        movedAt,
        // An unreadable history keeps dropping: it only removes thinking the new account cannot use.
        yield* input.loadCompactions.pipe(Effect.orElseSucceed(() => [])),
        input.providerThread.id,
      );
    if (moved !== null) {
      failedWaitingPins.delete(input.appThread.id);
      confirmedPins.delete(input.appThread.id);
      // A retry after a partial apply finds the move already recorded in this turn's record.
      return moved || drops;
    }
    const routerProvider = routerProviderOf(input.providerThread.driver);
    // A hub whose router takes account-choice overrides needs no pins: the process's headers carry
    // the choice, and only an override a change could not deliver is retried here.
    // Before the first hub read this falls through to the pin path, which handles that start.
    const overrideHub = routerProvider
      ? yield* routedHub(input.providerThread.providerInstanceId, false)
      : null;
    if (overrideHub?.state?.capability) {
      confirmedPins.delete(input.appThread.id);
      const owed = owedOverrides.get(input.appThread.id);
      const waits =
        routerProvider === "claude" &&
        choice !== null &&
        choice.sourceId === overrideHub.sourceId &&
        threadAccountChoiceStalls(choice, yield* Clock.currentTimeMillis);
      if (owed === undefined || (input.stallOnly && !waits)) {
        failedWaitingPins.delete(input.appThread.id);
        return drops;
      }
      const outcome = yield* sendOverride({
        appThread: input.appThread,
        providerThread: input.providerThread,
        move: owed.move,
      });
      if (outcome.kind === "owed" && waits) {
        failedWaitingPins.add(input.appThread.id);
        return yield* new RouterStallPinError({ threadId: input.appThread.id });
      }
      failedWaitingPins.delete(input.appThread.id);
      return drops;
    }
    if (!choice || !routerProvider) {
      failedWaitingPins.delete(input.appThread.id);
      confirmedPins.delete(input.appThread.id);
      return drops;
    }
    const provider = (yield* providers.getProviders).find(
      (candidate) => candidate.instanceId === input.providerThread.providerInstanceId,
    );
    const stall =
      routerProvider === "claude" &&
      threadAccountChoiceStalls(choice, yield* Clock.currentTimeMillis);
    let snapshots = yield* sources.current;
    if (stall && snapshots.length === 0) {
      const ready = yield* sources.firstRefreshDone.pipe(Effect.timeoutOption(TURN_PIN_TIMEOUT));
      if (Option.isNone(ready)) {
        failedWaitingPins.add(input.appThread.id);
        return yield* new RouterStallPinError({ threadId: input.appThread.id });
      }
      snapshots = yield* sources.current;
    }
    const hubSource = provider ? instanceAccountHub(provider, snapshots) : null;
    if (hubSource?.id !== choice.sourceId) {
      failedWaitingPins.delete(input.appThread.id);
      confirmedPins.delete(input.appThread.id);
      return drops;
    }
    if (!stall) failedWaitingPins.delete(input.appThread.id);
    if (input.stallOnly && !stall) return drops;
    const pin = yield* Effect.gen(function* () {
      if (!session) return false;
      const hub = yield* sources.hub(choice.sourceId);
      if (hub === null) return false;
      const account = (yield* sources.routerAlias(choice.sourceId))(choice.account);
      const key = [choice.sourceId, session, account, stall, drops].join("\0");
      const now = yield* DateTime.now;
      const confirmed = confirmedPins.get(input.appThread.id);
      if (
        confirmed?.key === key &&
        confirmed.expiresAtMs - DateTime.toEpochMillis(now) > PIN_RENEW_BEFORE_MS
      ) {
        return true;
      }
      confirmedPins.delete(input.appThread.id);
      const expiresAt = controlExpiry(now);
      yield* sources.pin(hub, {
        sessions: [session],
        account,
        stall,
        expiresAt,
        renew: true,
        move: drops,
        threadId: input.appThread.id,
      });
      confirmedPins.set(input.appThread.id, { key, expiresAtMs: Date.parse(expiresAt) });
      return true;
    }).pipe(
      Effect.timeout(TURN_PIN_TIMEOUT),
      Effect.tapError((cause) =>
        Effect.logWarning("Could not pin the thread's chosen account.", {
          threadId: input.appThread.id,
          cause,
        }),
      ),
      Effect.result,
    );
    // A router that just cut over to account choices refuses pins; read its controls again rather
    // than failing waiting turns until the next refresh (5-15 minutes).
    const cutOver =
      Result.isFailure(pin) &&
      (yield* Effect.gen(function* () {
        const hub = yield* sources.hub(choice.sourceId);
        if (hub === null) return false;
        const control = yield* sources.control(choice.sourceId, hub);
        if (!control.account_choice) return false;
        confirmedPins.delete(input.appThread.id);
        const outcome = yield* sendOverride({
          appThread: input.appThread,
          providerThread: input.providerThread,
          move: false,
        });
        return outcome.kind !== "owed" && outcome.kind !== "legacy";
      }).pipe(
        Effect.timeout(TURN_PIN_TIMEOUT),
        Effect.orElseSucceed(() => false),
      ));
    if ((Result.isSuccess(pin) && pin.success) || cutOver) {
      failedWaitingPins.delete(input.appThread.id);
    } else if (stall) {
      failedWaitingPins.add(input.appThread.id);
      return yield* new RouterStallPinError({
        threadId: input.appThread.id,
        ...(Result.isFailure(pin) ? { cause: pin.failure } : {}),
      });
    }
    return drops;
  });

  const pinFailed = (threadId: ThreadId) => Effect.sync(() => failedWaitingPins.has(threadId));

  const deferMove = (move: DeferredAccountMove) =>
    Effect.sync(() => {
      // A move read before its compaction's dispatch committed must not unset the flag.
      const current = pendingMoves.get(move.threadId);
      const dispatched =
        move.dispatched ||
        (current?.compactionMessageId === move.compactionMessageId && current.dispatched);
      pendingMoves.set(move.threadId, { ...move, dispatched });
    });
  const markDispatched = (threadId: ThreadId, compactionMessageId: MessageId) =>
    Effect.sync(() => {
      const pending = pendingMoves.get(threadId);
      if (pending?.compactionMessageId === compactionMessageId)
        pendingMoves.set(threadId, { ...pending, dispatched: true });
    });
  const cancelMove = (threadId: ThreadId, compactionMessageId: MessageId) =>
    Effect.sync(() => {
      if (pendingMoves.get(threadId)?.compactionMessageId === compactionMessageId)
        pendingMoves.delete(threadId);
    });
  const pendingMove = (threadId: ThreadId) => Effect.sync(() => pendingMoves.get(threadId));
  const oweUnpin = (threadId: ThreadId, owed: ReadonlyArray<OwedUnpin>) =>
    Effect.sync(() => {
      if (owed.length === 0) owedUnpins.delete(threadId);
      else owedUnpins.set(threadId, owed);
    });

  return {
    prepareTurn,
    pinFailed,
    deferMove,
    markDispatched,
    cancelMove,
    pendingMove,
    oweUnpin,
    forgetPin: (threadId: ThreadId) => Effect.sync(() => void confirmedPins.delete(threadId)),
    routerAccountFor,
    sendOverride,
    supersededVersion,
  } satisfies (typeof ThreadAccountRouting)["Service"];
});

export const layer = Layer.effect(ThreadAccountRouting, make);
