import { describe, expect, it } from "@effect/vitest";
import {
  type OrchestrationV2DomainEvent,
  ProviderInstanceId,
  type ServerProvider,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as RouterAccountSwitchNotices from "./RouterAccountSwitchNotices.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

const WORK = "account-1111111111111111";
const SPARE = "account-2222222222222222";
// The alias a router before 0.28.0 gave WORK, which an older snapshot can still carry.
const LEGACY_WORK = "account-aaaaaaaaaaaaaaa1";
const UNLISTED = "account-3333333333333333";
const threadId = "thread-1" as never;
const run = {
  threadId,
  modelSelection: { instanceId: ProviderInstanceId.make("claude"), model: "claude-sonnet-5-5" },
};

const snapshots = [
  {
    id: "hub",
    kind: "cliproxy",
    accounts: [
      { id: "a.json", driver: "claudeAgent", routerAlias: LEGACY_WORK, email: "work@example.com" },
      {
        id: "b.json",
        driver: "claudeAgent",
        routerAlias: SPARE,
        email: "spare@example.com",
        plan: "Pro",
      },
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

function testLayer(input: {
  readonly switches: Array<ReturnType<typeof switchAt>> | null;
  readonly written: Array<OrchestrationV2DomainEvent>;
  readonly reads?: Array<unknown>;
}) {
  const recorded = () =>
    new Set(
      input.written.flatMap((event) =>
        event.type === "turn-item.updated" ? [event.payload.id] : [],
      ),
    );
  return RouterAccountSwitchNotices.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          findThread: () =>
            Effect.succeed({ id: threadId, deletedAt: null, accountChoice: null } as never),
          getTurnItem: ({ itemId }) =>
            Effect.succeed((recorded().has(itemId) ? { id: itemId } : null) as never),
        }),
        Layer.mock(Orchestrator.OrchestratorV2)({
          resolveMessageProviderThread: () =>
            Effect.succeed({
              id: "provider-thread-1",
              driver: "claudeAgent",
              providerInstanceId: "claude",
              nativeThreadRef: { driver: "claudeAgent", nativeId: "session-1" },
            } as never),
          streamDomainEvents: Stream.empty,
        }),
        Layer.mock(EventSinkV2)({
          write: ({ events }) =>
            Effect.sync(() => {
              input.written.push(...events);
              return events as never;
            }),
        }),
        Layer.mock(ProviderRegistry.ProviderRegistry)({
          getProviders: Effect.succeed([
            {
              instanceId: "claude",
              driver: "claudeAgent",
              auth: { status: "authenticated", type: "customEndpoint" },
            } as unknown as ServerProvider,
          ]),
        }),
        Layer.mock(UsageLimitSources.UsageLimitSources)({
          current: Effect.succeed(snapshots),
          hub: () => Effect.succeed({ url: "http://hub.test", managementKey: "key" }),
          routerAlias: () =>
            Effect.succeed((alias: string) => (alias === LEGACY_WORK ? WORK : alias)),
          accountSwitches: (_hub, request) =>
            Effect.sync(() => {
              input.reads?.push(request);
              return input.switches;
            }),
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

describe("RouterAccountSwitchNotices", () => {
  it.effect("records each usage switch once, named as T3 names hub accounts", () => {
    const written: Array<OrchestrationV2DomainEvent> = [];
    const reads: Array<unknown> = [];
    return Effect.gen(function* () {
      const service = yield* RouterAccountSwitchNotices.RouterAccountSwitchNotices;
      expect(yield* service.recordSwitches(run)).toBe(2);
      // The router lists the same switches again on the next read.
      expect(yield* service.recordSwitches(run)).toBe(0);
      expect(reads).toEqual([
        { provider: "claude", session: "session-1" },
        { provider: "claude", session: "session-1" },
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
          message:
            "Switched from work@example.com to spare@example.com (Pro): work@example.com ran out of usage.",
          accountSwitch: { from: "work@example.com", to: "spare@example.com (Pro)" },
          level: "info",
          providerThreadId: "provider-thread-1",
        },
        {
          id: "router-account-switch:thread-1:sw-2",
          // An alias the hub no longer lists has no better name.
          message: `Switched from spare@example.com (Pro) to ${UNLISTED}: spare@example.com (Pro) ran out of usage.`,
          accountSwitch: { from: "spare@example.com (Pro)", to: UNLISTED },
          level: "info",
          providerThreadId: "provider-thread-1",
        },
      ]);
      expect(recorded[0]?.startedAt?.toString()).toContain("2026-12-03T01:20:00");
    }).pipe(
      Effect.provide(
        testLayer({
          switches: [
            switchAt("sw-1", WORK, SPARE),
            switchAt("sw-2", SPARE, UNLISTED),
            switchAt("sw-3", WORK, SPARE, "auth_error"),
          ],
          written,
          reads,
        }),
      ),
    );
  });

  it.effect("records nothing when the hub does not report switches", () => {
    const written: Array<OrchestrationV2DomainEvent> = [];
    return Effect.gen(function* () {
      const service = yield* RouterAccountSwitchNotices.RouterAccountSwitchNotices;
      expect(yield* service.recordSwitches(run)).toBe(0);
      expect(written).toEqual([]);
    }).pipe(Effect.provide(testLayer({ switches: null, written })));
  });
});
