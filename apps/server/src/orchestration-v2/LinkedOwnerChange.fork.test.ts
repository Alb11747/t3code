import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as TestClock from "effect/testing/TestClock";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as Harness from "../../testkit/ProviderReplayHarness.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import { descriptorOf, layerLinkingEnvironment } from "../peer/PeerLinks.testkit.ts";
import { PeerMcpClient, PeerTransportFailure } from "../peer/PeerMcpClient.ts";
import * as Remote from "../peer/RemoteReportToDelivery.fork.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { EffectOutboxV2 } from "./EffectOutbox.ts";
import { EventSinkV2 } from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import { Registration } from "./LinkedSubscriptions.fork.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Registry from "./ProviderAdapterRegistry.ts";
import * as Notices from "./ReportToNotices.fork.ts";

const instanceId = ProviderInstanceId.make("codex");
const threadId = ThreadId.make("source");
const owner = {
  environmentId: EnvironmentId.make("away"),
  threadId: ThreadId.make("listener"),
  on: "turn",
} as const;
const database = Sqlite.layerMemory;
const base = Layer.mergeAll(
  EventStore.layerFromOrchestrationEventStore.pipe(Layer.provide(OrchestrationEventStore.layer)),
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
  Harness.layerWithRegistry(
    { name: "owner-change" },
    Registry.layerFromAdapters([
      {
        instanceId,
        driver: ProviderDriverKind.make("codex"),
        getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
        planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
        openSession: () => Effect.die("No native session"),
      } as ProviderAdapter.ProviderAdapter["Service"],
    ]),
    { databaseLayer: database, runEffectWorker: false },
  ),
).pipe(Layer.provideMerge(database));

// Hold the real outbox offline before its first claim. Only the peer transport is a recorder.
it.effect.each([
  "unchanged",
  "owner cleared",
  "owner cleared and link reduced",
  "link reduced",
  "lost reply",
  "owner cleared after lost reply",
] as const)(
  "delivers once to a linked subscriber when the offline owner is changed (%s)",
  (mode) => {
    const losesReply = mode === "lost reply" || mode === "owner cleared after lost reply";
    const calls: string[] = [];
    const firstCall = Deferred.makeUnsafe<void>();
    const sent: unknown[] = [];
    const reduced = mode === "link reduced" || mode === "owner cleared and link reduced";
    const remote = Remote.layer.pipe(
      Layer.provide(
        Layer.succeed(
          PeerMcpClient,
          PeerMcpClient.of({
            call: ({ tool, arguments: args, success }) => {
              calls.push(tool);
              sent.push(args.notice);
              if (losesReply && calls.length === 1) {
                return Deferred.succeed(firstCall, undefined).pipe(
                  Effect.andThen(Effect.fail(PeerTransportFailure.from({ kind: "replyLost" }))),
                );
              }
              return Schema.decodeEffect(success)({ subscribed: true, next: [] }).pipe(
                Effect.orDie,
              );
            },
          }),
        ),
      ),
      Layer.provide(
        Layer.succeed(ServerEnvironmentIdentity, {
          getEnvironmentId: Effect.succeed(EnvironmentId.make("here")),
        }),
      ),
    );
    const layer = Notices.layer.pipe(Layer.provideMerge(remote), Layer.provideMerge(base));
    const run = (links: SqlClient.SqlClient) =>
      Effect.gen(function* () {
        const engine = yield* OrchestratorV2;
        const notices = yield* Notices.ReportToNotices;
        const worker = yield* Remote.RemoteReportToDelivery;
        const outbox = yield* EffectOutboxV2;
        const sql = yield* SqlClient.SqlClient;
        yield* links`
        INSERT INTO peer_environment_links
          (environment_id, secret_name, label, urls_json, access, linked_at, expires_at, fenced)
        VALUES (${owner.environmentId}, 'test', 'Peer', '[]', 'full-access',
                '1970-01-01T00:00:00.000Z', '2100-01-01T00:00:00.000Z', 1)
      `;
        yield* engine.dispatch({
          type: "thread.create",
          threadId,
          commandId: CommandId.make("create"),
          projectId: ProjectId.make("project:test"),
          title: "Source",
          modelSelection: { instanceId, model: "test" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
          ...(mode === "link reduced" ? {} : { reportTo: owner }),
        });
        const now = yield* DateTime.now;
        yield* engine
          .dispatch({
            type: "thread.metadata.update",
            threadId,
            commandId: CommandId.make("register"),
          })
          .pipe(
            Effect.provideService(Registration, {
              remove: false,
              entry: {
                threadId: owner.threadId,
                environmentId: owner.environmentId,
                boundAt: DateTime.formatIso(now),
                runtimeMode: "full-access",
                interactionMode: "default",
              },
            }),
          );
        yield* engine.dispatch({
          type: "message.dispatch",
          threadId,
          commandId: CommandId.make("work"),
          messageId: MessageId.make("work"),
          text: "Synthetic work",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const run = (yield* engine.getThreadProjection(threadId)).runs[0]!;
        const end = {
          id: EventId.make("done"),
          type: "run.updated",
          threadId,
          runId: run.id,
          occurredAt: now,
          payload: { ...run, status: "completed", startedAt: now, completedAt: now },
        } satisfies OrchestrationV2DomainEvent;
        yield* (yield* EventSinkV2).write({ events: [end] });
        yield* notices.handle(end);
        yield* notices.handle(end);
        if (reduced) yield* links`UPDATE peer_environment_links SET access = 'auto'`;
        if (mode !== "link reduced" && !losesReply) {
          yield* engine.dispatch({
            type: "thread.metadata.update",
            threadId,
            commandId: CommandId.make("update"),
            reportTo: mode === "unchanged" ? owner : null,
          });
        }
        expect((yield* engine.getThreadProjection(threadId)).thread.linkedSubscribers).toHaveLength(
          1,
        );
        const jobs = yield* sql<{
          effect_id: string;
        }>`SELECT effect_id FROM orchestration_v2_effect_outbox WHERE effect_type = 'peer-report-to.deliver'`;
        expect(jobs.length).toBeGreaterThan(0);
        yield* worker.start();
        if (losesReply) {
          yield* Deferred.await(firstCall);
          if (mode === "owner cleared after lost reply")
            yield* engine.dispatch({
              type: "thread.metadata.update",
              threadId,
              commandId: CommandId.make("clear"),
              reportTo: null,
            });
          yield* TestClock.adjust("1 second");
        }
        for (const job of jobs) yield* outbox.awaitSettled(job.effect_id);
        if (mode === "owner cleared after lost reply") {
          expect(calls).toEqual(["t3_peer_report_to", "t3_peer_subscription"]);
          expect(sent[1]).toMatchObject({
            inboxOnly: true,
            ownerNoticeId: (sent[0] as { messageId: string }).messageId,
          });
          return;
        }
        if (mode === "lost reply") {
          expect(calls).toEqual(["t3_peer_report_to", "t3_peer_report_to"]);
          expect(sent[0]).toBeDefined();
          expect(sent[1]).toEqual(sent[0]);
          return;
        }
        expect(calls).toEqual(
          reduced ? [] : [mode === "unchanged" ? "t3_peer_report_to" : "t3_peer_subscription"],
        );
      }).pipe(Effect.provide(layer));
    return Effect.gen(function* () {
      const peer = yield* Layer.build(layerLinkingEnvironment(descriptorOf("here", "Source")));
      yield* run(Context.get(peer, SqlClient.SqlClient)).pipe(
        Effect.provideService(PeerLinks, Context.get(peer, PeerLinks)),
      );
    }).pipe(Effect.scoped);
  },
);
