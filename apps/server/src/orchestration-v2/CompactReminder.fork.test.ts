import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ThreadId,
  UsageLimitSourceId,
  RunId,
  IDLE_COMPACTION_MESSAGE_PREFIX,
  IDLE_COMPACTION_TEXT,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import { HttpClient, HttpClientResponse } from "effect/http";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { UsageLimitSources } from "../usage/UsageLimitSources.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import { CommandReceiptStoreV2, layer as receiptLayer } from "./CommandReceiptStore.ts";
import { layerMemory as layerDatabase } from "../persistence/Sqlite.ts";
import { IdleCompactionService } from "./IdleCompactionService.ts";
import { makeReminderClient } from "./CompactReminder.fork.ts";
import { reminderGuard } from "./CompactReminderGuard.fork.ts";
import * as Layer from "effect/Layer";

const hub = { url: "http://fixture.test", managementKey: "fixture" };
const source = UsageLimitSourceId.make("hub");
const threadId = ThreadId.make("thread");
const hint = {
  thread_id: threadId,
  id: "generation",
  lane: "main",
  kind: "compact",
  role: "worker",
  cache: "warm",
  provider: "claude",
  safe_until: "2030-02-01T01:00:00Z",
  session: "session",
  account: "warm",
} as const;

it.effect.each([
  "success",
  "failed compaction",
  "events",
  "lost response",
  "expiry",
  "pin",
  "busy",
  "stale",
  "foreign",
  "claim lost",
  "failed outcome",
])("guards compact reminder %s", (scenario) =>
  Effect.gen(function* () {
    const receipts = yield* CommandReceiptStoreV2;
    const now = yield* DateTime.now;
    const writes: string[] = [];
    let queued = false;
    let sent = false;
    let attempts = 0;
    let pages = 0;
    let failed = false;
    const http = HttpClient.make((request) =>
      Effect.sync(() => {
        const url = new URL(request.url);
        assert.equal(request.headers.authorization, "Bearer fixture");
        if (request.method === "GET" && url.pathname.endsWith("/control/events")) {
          assert.equal(url.searchParams.get("after"), pages === 0 ? null : "cursor-" + pages);
          assert.equal(url.searchParams.get("wait_ms"), pages === 0 ? null : "10000");
          pages++;
          return HttpClientResponse.fromWeb(
            request,
            Response.json({
              cursor: "cursor-" + pages,
              resync: pages === 1,
              ...(pages === 1
                ? { waits: [hint, { ...hint, id: "not-main", lane: "native:other" }] }
                : {}),
              events:
                pages === 1
                  ? []
                  : [
                      {
                        id: "cursor-" + pages,
                        change: pages === 2 ? "change" : "end",
                        wait: { ...hint, outcome: "queued" },
                      },
                    ],
            }),
          );
        }
        if (request.method === "GET") {
          assert.equal(url.searchParams.get("id"), hint.id);
          assert.isTrue(url.pathname.endsWith("/control/waits"));
          return HttpClientResponse.fromWeb(
            request,
            Response.json({
              active: true,
              wait: {
                ...hint,
                ...(scenario === "stale" ? { id: "other" } : {}),
                ...(queued ? { outcome: "queued" } : {}),
                ...(scenario === "expiry" && attempts > 0
                  ? { safe_until: "1970-01-01T00:00:00Z" }
                  : {}),
              },
            }),
          );
        }
        assert.equal(request.method, "PUT");
        assert.isTrue(url.pathname.endsWith("/control/compact-outcome"));
        assert.isTrue(request.body._tag === "Uint8Array");
        const body = JSON.parse(
          new TextDecoder().decode(
            request.body._tag === "Uint8Array" ? request.body.body : undefined,
          ),
        );
        assert.deepEqual(body, {
          id: hint.id,
          thread_id: threadId,
          session: hint.session,
          lane: hint.lane,
          outcome: body.outcome,
        });
        writes.push(body.outcome);
        if (body.outcome === "queued") queued = true;
        if (
          (scenario === "lost response" && queued) ||
          (scenario === "failed outcome" && body.outcome === "completed" && !failed)
        ) {
          failed = true;
          return HttpClientResponse.fromWeb(request, Response.json({}, { status: 503 }));
        }
        return HttpClientResponse.fromWeb(
          request,
          Response.json({ changed: scenario !== "claim lost" }),
        );
      }),
    );
    const thread = {
      activeProviderThreadId: "active",
      providerInstanceId: "claude",
      accountChoice: scenario === "pin" ? {} : null,
    };
    const make = makeReminderClient.pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provideService(CommandReceiptStoreV2, receipts),
      Effect.provideService(ProviderRegistry, {
        getProviders: Effect.succeed([
          {
            instanceId: "claude",
            driver: "claudeAgent",
            auth: { type: "customEndpoint", endpoint: hub.url },
          },
        ]),
      } as unknown as typeof ProviderRegistry.Service),
      Effect.provideService(UsageLimitSources, {
        hub: () => Effect.succeed(pages >= 3 ? null : hub),
        current: Effect.succeed([{ id: source, kind: "cliproxy", endpoint: hub.url }]),
      } as unknown as typeof UsageLimitSources.Service),
      Effect.provideService(ProjectionStoreV2, {
        getThread: () => Effect.succeed(thread),
        getThreadRecords: () =>
          Effect.succeed({
            thread,
            turnItems: [
              {
                runId: "done",
                type: "compaction",
                status: scenario === "failed compaction" ? "failed" : "completed",
              },
            ],
            providerThreads: [
              {
                id: "active",
                driver: "claudeAgent",
                providerInstanceId: "claude",
                nativeThreadRef: { nativeId: scenario === "foreign" ? "alien" : "session" },
              },
            ],
          }),
        getMessagesById: (_: unknown, ids: string[]) =>
          Effect.succeed(
            new Map(
              sent
                ? [
                    [
                      ids[0],
                      {
                        runId: "done",
                        text: IDLE_COMPACTION_TEXT,
                        creationSource: "server",
                        idleCompaction: "beforeCacheExpires",
                        createdAt: now,
                      },
                    ],
                  ]
                : [],
            ),
          ),
        getRun: () =>
          Effect.succeed({
            providerThreadId: "active",
            id: "done",
            status: "completed",
            completedAt: now,
            userMessageId: IDLE_COMPACTION_MESSAGE_PREFIX + "thread:before",
          }),
      } as unknown as typeof ProjectionStoreV2.Service),
      Effect.provideService(IdleCompactionService, {
        reminder: {
          evaluate: () => Effect.succeed(scenario === "busy" ? null : RunId.make("before")),
          dispatch: () =>
            Effect.gen(function* () {
              attempts++;
              sent = yield* yield* reminderGuard;
            }),
        },
      } as unknown as typeof IdleCompactionService.Service),
      Effect.provide(NodeCrypto.layer),
    );
    if (scenario === "events") {
      const client = yield* make;
      yield* client.subscribe(source);
      assert.equal(pages, 3);
      assert.equal(attempts, 1);
      assert.deepEqual(writes, ["queued", "completed"]);
      return;
    }
    for (let i = 0; i < 3; i++) {
      const client = yield* make;
      const result = yield* client.check(source, hub, hint).pipe(Effect.result);
      if (result._tag === "Failure") assert.isTrue(failed);
    }
    if (scenario === "failed compaction") {
      assert.isTrue(sent);
      assert.equal(attempts, 1);
      assert.deepEqual(writes, ["queued", "refused", "refused"]);
      return;
    }
    if (scenario === "success" || scenario === "failed outcome") {
      assert.isTrue(sent);
      assert.equal(attempts, 1);
      assert.deepEqual(writes, ["queued", "completed", "completed"]);
    } else {
      assert.isFalse(sent);
      if (scenario === "busy" || scenario === "pin")
        assert.deepEqual(writes, ["ineligible", "ineligible", "ineligible"]);
      else if (scenario === "stale" || scenario === "foreign") assert.deepEqual(writes, []);
      else assert.deepEqual(writes, ["queued"]);
    }
  }).pipe(Effect.provide(receiptLayer.pipe(Layer.provide(layerDatabase)))),
);
