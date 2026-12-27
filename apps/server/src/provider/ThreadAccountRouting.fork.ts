import {
  CommandId,
  MessageId,
  type ProviderThreadId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  providerBehindHub,
  type ThreadAccountChoice,
  type ThreadAccountLateMove,
  threadAccountChoiceFor,
  threadAccountMoveSent,
  type ThreadAccountError,
  threadAccountChoiceStalls,
} from "@t3tools/contracts/threadAccount.fork";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderThread,
  OrchestrationV2RunAttempt,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { instanceAccountHub } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import type { EventSinkV2Shape } from "../orchestration-v2/EventSink.ts";
import { bare, routerProviderOf } from "../usage/cliproxyApi.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";

// The router rejects pins that expire more than seven days ahead.
const CONTROL_LIFETIME_MS = 7 * 24 * 60 * 60 * 1000 - 60 * 60 * 1000;
// Turn starts share a few effect-worker slots, so a dead hub must not hold them; a missed renewal
// only lets the week-long pin run a little closer to expiry.
const TURN_PIN_TIMEOUT = "3 seconds";
// Each pin restarts the router's hold on the session and labels it cold, so a turn re-sends an
// unchanged pin only once it is this close to expiring (Dec 9: a busy thread re-pinned every turn).
const PIN_RENEW_BEFORE_MS = 24 * 60 * 60 * 1000;
// How long a router call without an answer can still arrive; turns look for its pin until then.
const LATE_MOVE_MS = 10 * 60 * 1000;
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
  /** Whether the router named another account as the owner of the conversation's thinking. */
  readonly dropsThinking: boolean;
  /** For reads: the account's name and its wait-when-out setting. */
  readonly account: string;
  readonly waitWhenOut: boolean;
  readonly compaction: Effect.Effect<MoveCompactionState>;
  /**
   * Pins and records the new account; whether the conversation then carries thinking the old
   * account signed, read when it applies since the turn's model may differ from the deferring one.
   */
  readonly apply: Effect.Effect<boolean, ThreadAccountError>;
}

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

interface PrepareTurnInput<E> {
  readonly appThread: OrchestrationV2AppThread;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly stallOnly?: true;
  readonly loadLegacyAccountMove?: Effect.Effect<string | undefined>;
  readonly loadCompactions: Effect.Effect<ReadonlyArray<OrchestrationV2TurnItem>, E>;
}

/** Router pins that going back to Automatic could not remove. */
export interface OwedUnpin {
  readonly sourceId: UsageLimitSourceId;
  readonly sessions: ReadonlyArray<string>;
}

/**
 * Stores `next` as the thread's choice if it still stores `replaces`; whether it did. False also
 * when the write failed, so a caller never acts on a mark that is not there.
 */
export type SaveAccountChoice = (
  threadId: ThreadId,
  replaces: ThreadAccountChoice | null,
  next: ThreadAccountChoice | null,
  /** Also stores, or with null forgets, a move that can still arrive. */
  lateMove?: ThreadAccountLateMove | null,
) => Effect.Effect<boolean>;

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
   * Clears a choice whose one-time move was sent, once the router no longer lists that pin: the
   * thread is on Automatic then. Whether it cleared it. Reads the router only for such a choice.
   */
  readonly settleMove: (
    thread: Pick<OrchestrationV2AppThread, "id" | "accountChoice">,
  ) => Effect.Effect<boolean>;
  /** ThreadAccounts sets this: it can dispatch, and is built on top of this service. */
  readonly saveChoicesWith: (save: SaveAccountChoice) => Effect.Effect<void>;
}>("t3/provider/ThreadAccountRouting", {
  defaultValue: () => ({
    prepareTurn: () => Effect.succeed(false),
    pinFailed: () => Effect.succeed(false),
    deferMove: () => Effect.void,
    markDispatched: () => Effect.void,
    cancelMove: () => Effect.void,
    pendingMove: () => Effect.undefined,
    oweUnpin: () => Effect.void,
    forgetPin: () => Effect.void,
    settleMove: () => Effect.succeed(false),
    saveChoicesWith: () => Effect.void,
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
    const state =
      providerThread.id !== pending.providerThreadId || conversation !== pending.session
        ? // Its compaction cannot vouch for another conversation.
          "ended"
        : yield* pending.compaction;
    // A move replaced meanwhile is the newer move's to settle.
    if (state === "live" || pendingMoves.get(threadId) !== pending) return null;
    pendingMoves.delete(threadId);
    if (state === "ended") {
      // The thread stays on its account rather than moving with its whole context.
      yield* Effect.logWarning("Dropped an account move whose compaction did not complete.", {
        threadId,
        account: pending.account,
      });
      return null;
    }
    // One attempt: a failed move leaves the thread on its account rather than retrying each turn.
    return yield* pending.apply.pipe(
      Effect.timeout(MOVE_TIMEOUT),
      Effect.catchCause((cause) =>
        Effect.logWarning("Could not apply the account move after compaction.", {
          threadId,
          account: pending.account,
          cause,
        }).pipe(Effect.as(null)),
      ),
    );
  });

  let saveChoice: SaveAccountChoice = () => Effect.succeed(false);
  // Marked before the router has the pin, so a read meanwhile must not take it for used up.
  const sendingMoves = new Set<ThreadId>();

  // The session's pins on the choice's account; undefined when the router does not answer.
  const pinsOf = Effect.fn("ThreadAccountRouting.pinsOf")(
    function* (choice: Pick<ThreadAccountChoice, "sourceId" | "account">, session: string) {
      const hub = yield* sources.hub(choice.sourceId);
      if (hub === null) return undefined;
      const { pins } = yield* sources.control(choice.sourceId, hub);
      const rename = yield* sources.routerAlias(choice.sourceId);
      return (pins ?? []).filter(
        (pin) =>
          bare(pin.session) === bare(session) && rename(pin.account) === rename(choice.account),
      );
    },
    Effect.timeout(TURN_PIN_TIMEOUT),
    Effect.orElseSucceed(() => undefined),
  );
  const removePin = Effect.fn("ThreadAccountRouting.removePin")(
    function* (threadId: ThreadId, choice: Pick<ThreadAccountChoice, "sourceId">, session: string) {
      const hub = yield* sources.hub(choice.sourceId);
      if (hub === null) return false;
      yield* sources.unpin(hub, [session], threadId);
      return true;
    },
    Effect.timeout(TURN_PIN_TIMEOUT),
    Effect.catchCause((cause) =>
      Effect.logWarning("Could not remove a router pin.", { cause }).pipe(Effect.as(false)),
    ),
  );

  // Whether the choice's plan is over and the session has no pin left on it. The router decides: the
  // account list can still show an end that a renewal removed. The pin goes before the choice does,
  // since the router refuses each request of a waiting pin on an ended account. If that fails, the
  // stored choice makes the next turn try again, also after a restart.
  const releaseEnded = Effect.fn("ThreadAccountRouting.releaseEnded")(
    function* (threadId: ThreadId, choice: ThreadAccountChoice, session: string | undefined) {
      const hub = yield* sources.hub(choice.sourceId);
      if (hub === null) return false;
      const { ends, pins } = yield* sources.control(choice.sourceId, hub);
      const rename = yield* sources.routerAlias(choice.sourceId);
      const now = yield* Clock.currentTimeMillis;
      const chosen = (entry: { readonly account: string }) =>
        rename(entry.account) === rename(choice.account);
      if (!ends?.some((end) => chosen(end) && Date.parse(end.ends_at) <= now)) return false;
      const pinned =
        session !== undefined &&
        pins?.some((pin) => chosen(pin) && bare(pin.session) === bare(session));
      return !pinned || (yield* removePin(threadId, choice, session));
    },
    Effect.timeout(TURN_PIN_TIMEOUT),
    Effect.orElseSucceed(() => false),
  );

  const settle = Effect.fn("ThreadAccountRouting.settleMove")(function* (
    thread: Pick<OrchestrationV2AppThread, "id" | "accountChoice">,
    // Known at a turn's start: a new conversation never uses up the old one's move.
    turnSession?: string | null,
  ) {
    const choice = thread.accountChoice;
    const sent = choice?.movePin;
    if (!choice || sent?.session === undefined || sendingMoves.has(thread.id)) return false;
    // A fork or side chat copies its source's choice, whose one move belongs to the source.
    if (sent.threadId === thread.id) {
      const pins = yield* pinsOf(choice, sent.session);
      if (pins === undefined) return false;
      if (pins.some((pin) => pin.move === true && pin.stall !== true)) {
        if (turnSession == null || turnSession === sent.session) return false;
        yield* removePin(thread.id, choice, sent.session);
      } else if (pins.length > 0) {
        // The wait this move ended while the router was away, or a newer choice's that is not stored
        // yet. Only a turn's start removes it, and only once the old choice was still there.
        if (turnSession == null || !(yield* saveChoice(thread.id, choice, null))) return false;
        yield* removePin(thread.id, choice, sent.session);
        return true;
      }
    }
    return yield* saveChoice(thread.id, choice, null);
  });

  // A move that arrived after its own turn went on would take the now warm thread away. Only that
  // very pin goes: a person's or another tool's has another expiry.
  const dropLateMove = Effect.fn("ThreadAccountRouting.dropLateMove")(function* (
    thread: OrchestrationV2AppThread,
  ) {
    const late = thread.accountLateMove;
    // A fork copies its source's record.
    if (late == null || late.threadId !== thread.id) return;
    const choice = thread.accountChoice ?? null;
    // Still the stored choice, so no turn has used it and this one may.
    if (choice?.movePin?.session === late.session && choice.movePin.sentAt === late.sentAt) return;
    const pins = yield* pinsOf(late, late.session);
    if (pins === undefined) return;
    const arrived = pins.some(
      (pin) =>
        pin.move === true &&
        pin.stall !== true &&
        pin.expires_at !== undefined &&
        Date.parse(pin.expires_at) === Date.parse(late.expiresAt),
    );
    if (arrived) {
      // It can have replaced a newer choice's waiting pin, which this turn then sends again.
      confirmedPins.delete(thread.id);
      // The next turn tries again.
      if (!(yield* removePin(thread.id, late, late.session))) return;
    } else if ((yield* Clock.currentTimeMillis) - Date.parse(late.sentAt) < LATE_MOVE_MS) return;
    yield* saveChoice(thread.id, choice, choice, null);
  });

  /**
   * Sends a choice's one-time move for the turn about to start. The mark is stored before the
   * router call, so neither a restart nor a lost reply sends the move twice, and never with
   * `renew`, which would bring back a pin the router already ended.
   */
  const moveOnce = Effect.fn("ThreadAccountRouting.moveOnce")(function* (
    threadId: ThreadId,
    choice: ThreadAccountChoice,
    providerThread: OrchestrationV2ProviderThread,
  ) {
    const session = providerThread.nativeThreadRef?.nativeId;
    const hub = yield* sources.hub(choice.sourceId);
    if (!session || hub === null) return;
    if (choice.movePin?.threadId !== threadId) {
      const pins = yield* pinsOf(choice, session);
      if (pins === undefined) {
        // This turn proceeds on Automatic. A later attempt could move a warm conversation.
        yield* saveChoice(threadId, choice, null);
        return;
      }
      if (pins.some((pin) => pin.stall !== true)) {
        // Pinned before the router had one-time moves, so the conversation has used the choice. A
        // move now could take it off its warm cache by surprise.
        yield* removePin(threadId, choice, session);
        yield* saveChoice(threadId, choice, null);
        return;
      }
    }
    const now = yield* DateTime.now;
    const sent = {
      ...choice,
      movePin: { threadId, session, sentAt: DateTime.formatIso(now) },
    };
    const expiresAt = controlExpiry(now);
    const account = (yield* sources.routerAlias(choice.sourceId))(choice.account);
    sendingMoves.add(threadId);
    yield* Effect.gen(function* () {
      if (!(yield* saveChoice(threadId, choice, sent))) return;
      yield* sources
        .pin(hub, {
          sessions: [session],
          account,
          stall: false,
          expiresAt,
          move: true,
          once: true,
          threadId,
        })
        .pipe(
          // Only the turn's own request can use the move, so sending it again is safe until this
          // turn starts and never after: a call that failed can still have reached the router.
          Effect.retry({ times: 2, schedule: Schedule.spaced("250 millis") }),
          Effect.timeout(TURN_PIN_TIMEOUT),
          Effect.catchCause((cause) =>
            Effect.logWarning("Could not confirm the thread's move to its chosen account.", {
              threadId,
              cause,
            }).pipe(
              // It can still arrive, so later turns look for it.
              Effect.andThen(
                saveChoice(threadId, sent, null, {
                  ...sent.movePin,
                  sourceId: choice.sourceId,
                  account: choice.account,
                  expiresAt,
                }),
              ),
            ),
          ),
        );
    }).pipe(Effect.ensuring(Effect.sync(() => void sendingMoves.delete(threadId))));
  });

  const prepareTurn = Effect.fn("ThreadAccountRouting.prepareTurn")(function* <E>(
    input: PrepareTurnInput<E>,
  ) {
    yield* settleOwedUnpins(
      input.appThread.id,
      threadAccountChoiceFor(input.appThread.accountChoice, input.providerThread.providerInstanceId)
        ?.sourceId,
    );
    if (!input.stallOnly) yield* dropLateMove(input.appThread);
    // The move pinned and recorded the new account itself; this turn's thread record predates it.
    // Like any move's next turn, it drops thinking the old account signed, if it had an owner.
    const moved = input.stallOnly
      ? null
      : yield* applyPendingMove(input.appThread.id, input.providerThread);
    if (moved !== null) {
      failedWaitingPins.delete(input.appThread.id);
      confirmedPins.delete(input.appThread.id);
      return moved;
    }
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
    const routerProvider = routerProviderOf(input.providerThread.driver);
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
    if (threadAccountMoveSent(choice)) {
      failedWaitingPins.delete(input.appThread.id);
      confirmedPins.delete(input.appThread.id);
      if (!input.stallOnly) yield* settle(input.appThread, session);
      return drops;
    }
    const movable = routerProvider === "claude" && !stall && choice.stallResumesAt === undefined;
    let snapshots = yield* sources.current;
    if ((stall || (movable && !input.stallOnly)) && snapshots.length === 0) {
      const ready = yield* sources.firstRefreshDone.pipe(Effect.timeoutOption(TURN_PIN_TIMEOUT));
      snapshots = yield* sources.current;
      // A failed refresh also signals completion. An empty list does not prove the hub changed.
      if (
        stall &&
        (Option.isNone(ready) ||
          (snapshots.length === 0 && provider && providerBehindHub(provider)))
      ) {
        failedWaitingPins.add(input.appThread.id);
        return yield* new RouterStallPinError({ threadId: input.appThread.id });
      }
    }
    const hubSource = provider ? instanceAccountHub(provider, snapshots) : null;
    if (hubSource?.id !== choice.sourceId) {
      failedWaitingPins.delete(input.appThread.id);
      confirmedPins.delete(input.appThread.id);
      return drops;
    }
    if (!stall) failedWaitingPins.delete(input.appThread.id);
    if (input.stallOnly && !stall) return drops;
    if (stall) {
      const rename = yield* sources.routerAlias(choice.sourceId);
      const now = yield* Clock.currentTimeMillis;
      const listedEnded = hubSource.accounts.some(
        (account) =>
          account.routerAlias !== undefined &&
          rename(account.routerAlias) === rename(choice.account) &&
          Date.parse(account.subscriptionEndsAt ?? "") <= now,
      );
      if (listedEnded && (yield* releaseEnded(input.appThread.id, choice, session ?? undefined))) {
        failedWaitingPins.delete(input.appThread.id);
        confirmedPins.delete(input.appThread.id);
        // Leaves a newer choice alone, which pinned its own account when it was made.
        yield* saveChoice(input.appThread.id, choice, null);
        return drops;
      }
    }
    if (movable && (yield* sources.movesOnce(choice.sourceId))) {
      confirmedPins.delete(input.appThread.id);
      yield* moveOnce(input.appThread.id, choice, input.providerThread);
      return drops;
    }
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
    if (Result.isSuccess(pin) && pin.success) {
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
    settleMove: (thread) => settle(thread),
    saveChoicesWith: (save) => Effect.sync(() => void (saveChoice = save)),
  } satisfies (typeof ThreadAccountRouting)["Service"];
});

export const layer = Layer.effect(ThreadAccountRouting, make);
