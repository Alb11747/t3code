import { describe, expect, it } from "@effect/vitest";
import {
  type OrchestrationV2DomainEvent,
  ProviderThreadId,
  type ServerProvider,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { DOMAIN_EVENT_RESUBSCRIBE_DELAY } from "../orchestration-v2/DomainEventWatch.fork.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as RouterAccountSwitchNotices from "./RouterAccountSwitchNotices.fork.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

const WORK = "account-1111111111111111";
const SPARE = "account-2222222222222222";
// The alias a router before 0.28.0 gave WORK, which an older snapshot can still carry.
const LEGACY_WORK = "account-aaaaaaaaaaaaaaa1";
const UNLISTED = "account-3333333333333333";
const threadId = "thread-1" as never;
const RAN = ProviderThreadId.make("provider-thread-ran");
// The conversation a next message would go to, after a provider switch.
const NEXT = ProviderThreadId.make("provider-thread-next");
const run = { threadId, providerThreadId: RAN };

const snapshots = [
  {
    id: "hub",
    kind: "cliproxy",
    origin: "http://hub.test",
    accounts: [
      { id: "a.json", driver: "claudeAgent", routerAlias: LEGACY_WORK, email: "work@example.com" },
      {
        id: "b.json",
        driver: "claudeAgent",
        routerAlias: SPARE,
        email: "spare@example.com",
        plan: "Claude Pro",
      },
      // Another provider's account does not make "work" ambiguous for Claude.
      { id: "c.json", driver: "codex", routerAlias: "account-4444", email: "work@other.test" },
    ],
  },
] as unknown as ReadonlyArray<UsageLimitSourceSnapshot>;

const switchAt = (id: string, from: string, to: string, reason = "usage_limit") => ({
  id,
  from,
  to,
  reason,
  at: "2026-12-03T01:20:00.000Z",
});
type Switches = Array<ReturnType<typeof switchAt>> | null;

function testLayer(input: {
  readonly switches: Effect.Effect<Switches>;
  readonly written: Array<OrchestrationV2DomainEvent>;
  readonly reads: Queue.Queue<unknown>;
  readonly writes: Queue.Queue<void>;
  readonly accountChoice?: unknown;
  readonly events?: ReadonlyArray<unknown>;
  /** Fails the first event stream and replays these after the watch resubscribes. */
  readonly eventsAfterFailure?: ReadonlyArray<unknown>;
}) {
  const recorded = () =>
    new Set(
      input.written.flatMap((event) =>
        event.type === "turn-item.updated" ? [event.payload.id] : [],
      ),
    );
  const providerThread = (id: ProviderThreadId, nativeId: string) => ({
    id,
    driver: "claudeAgent",
    providerInstanceId: "claude",
    nativeThreadRef: { driver: "claudeAgent", nativeId },
  });
  return RouterAccountSwitchNotices.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getTurnItem: ({ itemId }) =>
            Effect.succeed((recorded().has(itemId) ? { id: itemId } : null) as never),
        }),
        Layer.mock(Orchestrator.OrchestratorV2)({
          getThreadRecords: () =>
            Effect.succeed({
              thread: { id: threadId, deletedAt: null, accountChoice: input.accountChoice ?? null },
              providerThreads: [
                providerThread(NEXT, "session-next"),
                providerThread(RAN, "session-ran"),
              ],
            } as never),
          streamDomainEvents:
            input.eventsAfterFailure === undefined
              ? Stream.fromIterable((input.events ?? []) as never)
              : Stream.die(new Error("event stream lost")),
          domainEventsFromNow: Effect.succeed(
            Stream.fromIterable((input.eventsAfterFailure ?? []) as never),
          ),
        }),
        Layer.mock(EventSinkV2)({
          write: ({ events }) =>
            Effect.sync(() => {
              input.written.push(...events);
            }).pipe(
              Effect.andThen(Queue.offer(input.writes, undefined)),
              Effect.as(events as never),
            ),
        }),
        Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed([
            {
              instanceId: "claude",
              driver: "claudeAgent",
              auth: {
                status: "authenticated",
                type: "customEndpoint",
                endpoint: "http://hub.test",
              },
            } as unknown as ServerProvider,
          ]),
        }),
        Layer.mock(UsageLimitSources.UsageLimitSources)({
          current: Effect.succeed(snapshots),
          hub: () => Effect.succeed({ url: "http://hub.test", managementKey: "key" }),
          routerAlias: () =>
            Effect.succeed((alias: string) => (alias === LEGACY_WORK ? WORK : alias)),
          accountSwitches: (_hub, request) =>
            Queue.offer(input.reads, request).pipe(Effect.andThen(input.switches)),
        }),
      ),
    ),
  );
}

const notices = (events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
  events.flatMap((event) =>
    event.type === "turn-item.updated" && event.payload.type === "system_notice"
      ? [event.payload]
      : [],
  );

const withService = <A, E>(
  input: Omit<Parameters<typeof testLayer>[0], "written" | "reads" | "writes">,
  body: (context: {
    readonly service: RouterAccountSwitchNotices.RouterAccountSwitchNotices["Service"];
    readonly written: Array<OrchestrationV2DomainEvent>;
    readonly reads: Queue.Queue<unknown>;
    readonly writes: Queue.Queue<void>;
  }) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const written: Array<OrchestrationV2DomainEvent> = [];
    const reads = yield* Queue.unbounded<unknown>();
    const writes = yield* Queue.unbounded<void>();
    return yield* Effect.gen(function* () {
      const service = yield* RouterAccountSwitchNotices.RouterAccountSwitchNotices;
      return yield* body({ service, written, reads, writes });
    }).pipe(Effect.provide(testLayer({ ...input, written, reads, writes })));
  });

describe("RouterAccountSwitchNotices", () => {
  it.effect("records each usage switch of the run's conversation once, named as the chip", () =>
    withService(
      {
        switches: Effect.succeed([
          switchAt("sw-1", WORK, SPARE),
          switchAt("sw-2", SPARE, UNLISTED),
          switchAt("sw-3", WORK, SPARE, "auth_error"),
        ]),
      },
      ({ service, written, reads }) =>
        Effect.gen(function* () {
          expect(yield* service.recordSwitches(run)).toBe(2);
          // The router lists the same switches again on the next read.
          expect(yield* service.recordSwitches(run)).toBe(0);
          expect(yield* Queue.takeAll(reads)).toEqual([
            { provider: "claude", session: "session-ran" },
            { provider: "claude", session: "session-ran" },
          ]);
          const recorded = notices(written);
          expect(
            recorded.map(({ id, message, accountSwitch, level, providerThreadId }) => ({
              id,
              message,
              accountSwitch,
              level,
              providerThreadId,
            })),
          ).toEqual([
            {
              id: "router-account-switch:thread-1:sw-1",
              message: "Switched from work to spare (Pro): work ran out of usage.",
              accountSwitch: { from: "work", to: "spare (Pro)" },
              level: "info",
              providerThreadId: RAN,
            },
            {
              id: "router-account-switch:thread-1:sw-2",
              // An alias the hub no longer lists has no better name.
              message: `Switched from spare (Pro) to ${UNLISTED}: spare (Pro) ran out of usage.`,
              accountSwitch: { from: "spare (Pro)", to: UNLISTED },
              level: "info",
              providerThreadId: RAN,
            },
          ]);
          expect(recorded[0]?.startedAt?.toString()).toContain("2026-12-03T01:20:00");
        }),
    ),
  );

  it.effect("records nothing when the hub does not report switches", () =>
    withService({ switches: Effect.succeed(null) }, ({ service, written }) =>
      Effect.gen(function* () {
        expect(yield* service.recordSwitches(run)).toBe(0);
        expect(written).toEqual([]);
      }),
    ),
  );

  it.effect("skips the read for a thread pinned to its chosen account", () =>
    withService(
      {
        switches: Effect.succeed([switchAt("sw-1", WORK, SPARE)]),
        accountChoice: { sourceId: "hub", account: WORK, stall: false, instanceId: "claude" },
      },
      ({ service, written, reads }) =>
        Effect.gen(function* () {
          expect(yield* service.recordSwitches(run)).toBe(0);
          expect(yield* Queue.size(reads)).toBe(0);
          expect(written).toEqual([]);
        }),
    ),
  );

  it.effect.each([
    ["a hub that never answers", Effect.never],
    ["a failed read", Effect.die("hub went away")],
  ] as const)("records nothing after %s", ([, switches]) =>
    withService({ switches }, ({ service, written }) =>
      Effect.gen(function* () {
        const fiber = yield* Effect.forkChild(service.recordSwitches(run));
        yield* TestClock.adjust("5 seconds");
        expect(yield* Fiber.join(fiber)).toBe(0);
        expect(written).toEqual([]);
      }),
    ),
  );

  it.effect("reads at each run end and again after a delay, for late switches", () => {
    let switches: Switches = [];
    return withService(
      {
        switches: Effect.sync(() => switches),
        events: [
          { type: "run.updated", threadId, payload: { ...run, status: "running" } },
          { type: "run.updated", threadId, payload: { ...run, status: "completed" } },
        ],
      },
      ({ service, written, reads, writes }) =>
        Effect.gen(function* () {
          yield* service.start();
          yield* Queue.take(reads);
          expect(written).toEqual([]);
          // The router records the run's last switch after the run ended.
          switches = [switchAt("sw-late", WORK, SPARE)];
          yield* TestClock.adjust(RouterAccountSwitchNotices.RE_READ_DELAY);
          yield* Queue.take(reads);
          yield* Queue.take(writes);
          expect(notices(written).map((notice) => notice.id)).toEqual([
            "router-account-switch:thread-1:sw-late",
          ]);
          expect(yield* Queue.size(reads)).toBe(0);
        }).pipe(Effect.scoped),
    );
  });

  // Dec 12, 2026: a failed domain event stream stopped switch notices until a restart.
  it.effect("keeps reading run ends after the event stream fails", () =>
    withService(
      {
        switches: Effect.succeed([]),
        eventsAfterFailure: [
          { type: "run.updated", threadId, payload: { ...run, status: "completed" } },
        ],
      },
      ({ service, reads }) =>
        Effect.gen(function* () {
          yield* service.start();
          yield* TestClock.adjust(DOMAIN_EVENT_RESUBSCRIBE_DELAY);
          expect(yield* Queue.take(reads)).toEqual({ provider: "claude", session: "session-ran" });
        }).pipe(Effect.scoped),
    ),
  );
});
