import {
  threadAccountChoiceFor,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
  type PacedWindow,
  type ThreadId,
  type UsageLimitSourceError,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { controlExpiry } from "../provider/ThreadAccountRouting.fork.ts";
import { hubSourceOf } from "./ThreadAccountService.fork.ts";
import { type CliproxyHub, routerProviderOf } from "./cliproxyApi.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

const RENEW_EVERY_MS = 6 * 60 * 60 * 1000;

export class ClaudePacing extends Context.Reference<{
  readonly beforeTurn: (
    thread: OrchestrationV2AppThread,
    providerThread: OrchestrationV2ProviderThread,
  ) => Effect.Effect<void>;
  readonly sync: (
    threadId: ThreadId,
    hub: CliproxyHub,
    sessions: ReadonlyArray<string>,
    windows: ReadonlyArray<PacedWindow>,
  ) => Effect.Effect<void, UsageLimitSourceError>;
  readonly remove: (threadId: ThreadId) => Effect.Effect<void, UsageLimitSourceError>;
  readonly registeredThreads: () => IterableIterator<ThreadId>;
  readonly hasRegistration: (threadId: ThreadId) => boolean;
}>("t3/usage/ClaudePacing", {
  defaultValue: () => ({
    beforeTurn: () => Effect.void,
    sync: () => Effect.void,
    remove: () => Effect.void,
    registeredThreads: () => [][Symbol.iterator](),
    hasRegistration: () => false,
  }),
}) {}

export const layer = Layer.effect(
  ClaudePacing,
  Effect.gen(function* () {
    const sources = yield* UsageLimitSources.UsageLimitSources;
    const providers = yield* ProviderRegistry.ProviderRegistry;
    const lock = yield* KeyedLock.make<ThreadId>();
    const registered = new Map<
      ThreadId,
      {
        readonly hub: CliproxyHub;
        readonly sessions: ReadonlyArray<string>;
        readonly windows: string;
        readonly at: number;
      }
    >();
    const register = Effect.fn("ClaudePacing.register")(
      function* (
        threadId: ThreadId,
        hub: CliproxyHub,
        sessions: ReadonlyArray<string>,
        windows: ReadonlyArray<PacedWindow>,
      ) {
        if (sessions.length === 0) return;
        const previous = registered.get(threadId);
        const now = yield* DateTime.now;
        const at = DateTime.toEpochMillis(now);
        const key = windows.join(",");
        if (
          previous?.hub.url === hub.url &&
          previous.windows === key &&
          sessions.every((session) => previous.sessions.includes(session)) &&
          at - previous.at < RENEW_EVERY_MS
        )
          return;
        const next =
          previous?.hub.url === hub.url
            ? [...new Set([...previous.sessions, ...sessions])]
            : sessions;
        yield* sources.pace(hub, next, windows, controlExpiry(now));
        registered.set(threadId, { hub, sessions: next, windows: key, at });
        if (previous !== undefined && previous.hub.url !== hub.url) {
          yield* sources.unpace(previous.hub, previous.sessions).pipe(
            Effect.timeout("1 second"),
            Effect.catch((cause) =>
              Effect.logWarning("Could not remove pacing from the former router.", {
                threadId,
                cause,
              }),
            ),
          );
        }
      },
      (effect, threadId) => lock.withLock(threadId, effect),
    );

    const remove = Effect.fn("ClaudePacing.remove")(
      function* (threadId: ThreadId) {
        const previous = registered.get(threadId);
        if (previous === undefined) return;
        yield* sources.unpace(previous.hub, previous.sessions);
        registered.delete(threadId);
      },
      (effect, threadId) => lock.withLock(threadId, effect),
    );

    const beforeTurn = Effect.fn("ClaudePacing.beforeTurn")(
      function* (thread: OrchestrationV2AppThread, providerThread: OrchestrationV2ProviderThread) {
        const nativeId = providerThread.nativeThreadRef?.nativeId;
        if (
          nativeId == null ||
          thread.paced == null ||
          routerProviderOf(providerThread.driver) !== "claude"
        )
          return;
        const instanceId = providerThread.providerInstanceId;
        const choice = threadAccountChoiceFor(thread.accountChoice, instanceId);
        const provider = (yield* providers.getProviders).find(
          (entry) => entry.instanceId === instanceId,
        );
        const sourceId =
          choice?.sourceId ??
          (provider ? hubSourceOf(provider, yield* sources.current)?.id : undefined);
        const hub = sourceId === undefined ? null : yield* sources.hub(sourceId);
        if (hub !== null) yield* register(thread.id, hub, [nativeId], thread.paced.windows);
      },
      (effect, thread) =>
        effect.pipe(
          Effect.timeout("5 seconds"),
          Effect.catchCause((cause) =>
            Effect.logWarning("Could not register pacing before a Claude turn.", {
              threadId: thread.id,
              cause,
            }),
          ),
        ),
    );

    return {
      beforeTurn,
      sync: register,
      remove,
      registeredThreads: () => registered.keys(),
      hasRegistration: (threadId: ThreadId) => registered.has(threadId),
    };
  }),
);
