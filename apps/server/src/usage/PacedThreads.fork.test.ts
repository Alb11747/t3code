import { expect, it } from "@effect/vitest";
import {
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ThreadId,
  UsageLimitSourceId,
  UsageLimitSourceError,
  type OrchestrationV2AppThread,
  type ServerProvider,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ClaudePacing from "./ClaudePacing.fork.ts";
import * as CodexPacing from "./CodexPacing.fork.ts";
import * as PacedThreads from "./PacedThreads.fork.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

const sourceId = UsageLimitSourceId.make("hub");
const hub = { url: "http://hub.test", managementKey: "key" };

const harness = (driver: "codex" | "claudeAgent", options: { readonly booting?: boolean } = {}) => {
  const instanceId = ProviderInstanceId.make(driver);
  const threadId = ThreadId.make(`thread:paced-${driver}`);
  const state = {
    thread: {
      id: threadId,
      archivedAt: null,
      modelSelection: { instanceId, model: "test" },
      activeProviderThreadId: ProviderThreadId.make("provider-thread"),
      paced: { windows: ["5h"] },
      pacedUntil: null,
    } as unknown as OrchestrationV2AppThread,
    ahead: true,
    listed: true,
    pickFails: false,
    dispatched: [] as Array<string | null | undefined>,
    paced: [] as Array<ReadonlyArray<string>>,
    unpaced: [] as Array<ReadonlyArray<string>>,
    unreachableHub: undefined as string | undefined,
    hubReads: [] as UsageLimitSourceId[],
    otherInstanceSession: false,
  };
  const layer = Layer.mergeAll(
    Layer.mock(ProjectionStore.ProjectionStoreV2)({
      getPacedThreads: () => Effect.succeed(state.listed ? [state.thread] : []),
      getThreadRecords: () =>
        Effect.succeed({
          providerThreads: [
            {
              id: ProviderThreadId.make("provider-thread"),
              driver: ProviderDriverKind.make(driver),
              providerInstanceId: instanceId,
              nativeThreadRef: { nativeId: "native-session" },
            },
            ...(state.otherInstanceSession
              ? [
                  {
                    id: ProviderThreadId.make("other-thread"),
                    driver: ProviderDriverKind.make(driver),
                    providerInstanceId: ProviderInstanceId.make("other"),
                    nativeThreadRef: { nativeId: "other-session" },
                  },
                ]
              : []),
          ],
        } as never),
    }),
    Layer.mock(Orchestrator.OrchestratorV2)({
      streamDomainEvents: Stream.empty,
      dispatch: (command) =>
        Effect.sync(() => {
          if (command.type !== "thread.metadata.update") return { sequence: 0 } as never;
          state.dispatched.push(command.pacedUntil);
          state.thread = { ...state.thread, pacedUntil: command.pacedUntil ?? null };
          return { sequence: 0 } as never;
        }),
    }),
    Layer.mock(UsageLimitSources.UsageLimitSources)({
      current: Effect.succeed([
        {
          id: sourceId,
          kind: "cliproxy",
          origin: hub.url,
          accounts: [{ driver: ProviderDriverKind.make(driver) }],
        } as never,
      ]),
      nextPick: () =>
        Effect.succeed(
          state.pickFails ? null : ({ account: "account-a", current: null, owner: null } as never),
        ),
      hub: (id) =>
        Effect.sync(() => {
          state.hubReads.push(id);
          return id === sourceId ? hub : { ...hub, url: "http://old-hub.test" };
        }),
      routerAlias: () => Effect.succeed((alias: string) => alias),
      control: () =>
        Effect.succeed({
          accounts: [
            {
              account: "account-a",
              provider: "codex",
              pace: {
                "5h": { used: 60, line: 40, ahead: state.ahead, until: "1970-01-01T02:00:00Z" },
              },
            },
          ],
        }),
      pace: (_hub, sessions) => Effect.sync(() => void state.paced.push(sessions)),
      unpace: (source, sessions) =>
        Effect.suspend(() =>
          source.url === state.unreachableHub
            ? Effect.fail(new UsageLimitSourceError({ detail: "Former hub is unreachable." }))
            : Effect.sync(() => void state.unpaced.push(sessions)),
        ),
    }),
    Layer.mock(ProviderRegistry.ProviderRegistry)({
      getProviders: Effect.suspend(() =>
        Effect.succeed(
          options.booting === true
            ? []
            : [
                {
                  instanceId,
                  driver: ProviderDriverKind.make(driver),
                  auth: { type: "customEndpoint", endpoint: hub.url },
                } as ServerProvider,
              ],
        ),
      ),
    }),
  );
  return {
    state,
    layer: Layer.merge(ClaudePacing.layer, CodexPacing.layer).pipe(Layer.provideMerge(layer)),
    threadId,
  };
};

it.effect("holds a paced Codex thread while its account is ahead, then clears the hold", () => {
  const { state, layer } = harness("codex");
  return Effect.gen(function* () {
    yield* PacedThreads.make;
    yield* TestClock.adjust("5 seconds");
    expect(state.dispatched).toEqual(["1970-01-01T02:00:00.000Z"]);

    // An unreadable pick keeps the hold.
    state.pickFails = true;
    yield* TestClock.adjust("60 seconds");
    expect(state.dispatched).toEqual(["1970-01-01T02:00:00.000Z"]);

    // Clearing the hold is what starts the queue (the Orchestrator does it on `pacedUntil: null`).
    state.pickFails = false;
    state.ahead = false;
    yield* TestClock.adjust("60 seconds");
    expect(state.dispatched).toEqual(["1970-01-01T02:00:00.000Z", null]);
    expect(state.paced).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layer));
});

it.effect("registers a paced Claude thread's sessions and removes them when pacing ends", () => {
  const { state, layer } = harness("claudeAgent");
  return Effect.gen(function* () {
    yield* PacedThreads.make;
    yield* TestClock.adjust("5 seconds");
    expect(state.paced).toEqual([["native-session"]]);

    // An unchanged thread is not posted again before its renewal is due.
    yield* TestClock.adjust("60 seconds");
    expect(state.paced).toHaveLength(1);

    state.listed = false;
    yield* TestClock.adjust("60 seconds");
    expect(state.unpaced).toEqual([["native-session"]]);
    expect(state.dispatched).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layer));
});

it.effect.each(["claudeAgent", "codex"] as const)(
  "uses the matched %s hub when a stored choice points elsewhere",
  (driver) => {
    const { state, layer } = harness(driver);
    state.otherInstanceSession = true;
    state.thread = {
      ...state.thread,
      accountChoice: {
        sourceId: UsageLimitSourceId.make("old-hub"),
        account: "account-1111111111111111" as never,
        stall: false,
        instanceId: state.thread.modelSelection.instanceId,
      },
    };
    return Effect.gen(function* () {
      yield* PacedThreads.make;
      yield* TestClock.adjust("5 seconds");
      expect(state.hubReads).toEqual([sourceId]);
      if (driver === "claudeAgent") expect(state.paced).toEqual([["native-session"]]);
      else expect(state.dispatched).toEqual(["1970-01-01T02:00:00.000Z"]);
    }).pipe(Effect.scoped, Effect.provide(layer));
  },
);

it.effect("keeps a Codex hold it cannot check yet, as at startup", () => {
  const { state, layer } = harness("codex", { booting: true });
  state.thread = { ...state.thread, pacedUntil: "1970-01-01T02:00:00.000Z" };
  return Effect.gen(function* () {
    yield* PacedThreads.make;
    yield* TestClock.adjust("5 seconds");
    expect(state.dispatched).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layer));
});

it.effect("registers a Claude session at its new hub even if the former hub is unreachable", () => {
  const { state, layer, threadId } = harness("claudeAgent");
  return Effect.gen(function* () {
    const pacing = yield* ClaudePacing.ClaudePacing;
    yield* pacing.sync(threadId, hub, ["old-session"], ["5h"]);
    state.unreachableHub = hub.url;
    const newHub = { ...hub, url: "http://new-hub.test" };
    yield* pacing.sync(threadId, newHub, ["new-session"], ["5h"]);
    expect(state.paced).toEqual([["old-session"], ["new-session"]]);
    yield* pacing.remove(threadId);
    expect(state.unpaced).toEqual([["new-session"]]);
  }).pipe(Effect.provide(layer));
});
