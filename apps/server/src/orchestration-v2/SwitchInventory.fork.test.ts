import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  IsoDateTime,
  EventId,
  ProviderSessionId,
  ProviderThreadId,
  ScheduledTaskId,
  MessageId,
  NodeId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import {
  makeMessage,
  makeRun,
  makeProviderThread,
  providerThreadUpdatedEvent,
  makeTurnItem,
  makeThread,
  threadCreatedEvent,
  messageUpdatedEvent,
  runEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import { prepareShadowContinuation } from "./SwitchDispatch.fork.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { ProviderEventIngestorV2 } from "./ProviderEventIngestor.ts";
import { CODEX_DRIVER, layerTest, modelSelection } from "./ProviderEventIngestor.fork.testkit.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { openObligations } from "./SwitchObligations.fork.ts";
import { openInventoryContent } from "./SwitchContent.fork.ts";
import { replayInventory, scanInventory } from "./SwitchInventory.fork.ts";

const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
it.effect("replays committed references across a restart, late tool completion and steering", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fs.makeTempDirectoryScoped({ prefix: "switch-inventory-" });
    const dir = path.join(home, "private-index");
    const database = path.join(home, "history.sqlite");
    const open = () =>
      EventSink.layer.pipe(
        Layer.provideMerge(
          Layer.merge(
            EventStore.layer,
            ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
          ),
        ),
        Layer.provide(Sqlite.layerFromPath(database)),
      );
    const thread = ThreadId.make("private-thread");
    const runId = RunId.make("private-run");
    const now = DateTime.makeUnsafe("2027-01-01T00:00:00Z");
    const marker = fs.readFileString(path.join(dir, "handoff.json"));
    const tool = makeTurnItem(thread, TurnItemId.make("private-call"), now, {
      type: "command_execution",
      runId,
      status: "running",
      input: "private command",
    });
    const approval = {
      type: "runtime-request.updated",
      id: EventId.make("approval-pending"),
      threadId: thread,
      runId,
      occurredAt: now,
      payload: {
        id: RuntimeRequestId.make("private-request"),
        nodeId: NodeId.make("private-node"),
        providerTurnId: null,
        nativeRequestRef: null,
        kind: "command",
        status: "pending",
        responseCapability: { type: "message" },
        createdAt: now,
        resolvedAt: null,
      },
    } as const;
    const before = yield* Effect.gen(function* () {
      const store = yield* EventStore.EventStoreV2;
      const sink = yield* EventSink.EventSinkV2;
      const run = makeRun(thread, runId, now, { status: "running" });
      const stored = yield* store.append({
        events: [
          ...Array.from({ length: 4 }, (_, index) =>
            turnItemUpdatedEvent(
              "answer-" + index,
              makeTurnItem(thread, TurnItemId.make("answer-" + index), now, {
                type: "assistant_message",
                messageId: MessageId.make("private-answer-" + index),
                text: "private forgotten commitment",
                phase: "final_answer",
                streaming: false,
              }),
            ),
          ),
          runEvent("start", "run.created", run),
          messageUpdatedEvent(
            "prompt",
            makeMessage(thread, run.userMessageId, now, {
              runId,
              role: "user",
              text: "private instruction",
              attachments: [
                {
                  id: "private-image",
                  type: "image",
                  name: "private.png",
                  mimeType: "image/png",
                  sizeBytes: 1,
                },
              ],
            }),
          ),
          turnItemUpdatedEvent("call", tool),
          {
            type: "run.background-work-cancelled",
            id: EventId.make("cancel"),
            threadId: thread,
            occurredAt: now,
            payload: {
              runId,
              restartCancelledBackgroundWork: [
                { kind: "shell", id: tool.id, label: "private job" },
              ],
            },
          },
          approval,
        ],
      });
      yield* scanInventory(sink, thread, dir);
      const raw = yield* marker;
      const pages = yield* Stream.runCollect(replayInventory(sink, thread, runId, raw));
      expect(pages[0]?.priorFinals?.map((entry) => entry.sequence)).toEqual(
        stored.slice(1, 4).map((event) => event.sequence),
      );
      expect(pages[0]?.turn[1]).toMatchObject({ kind: "user", attachments: 1 });
      expect(pages[0]?.turn[2]).toMatchObject({ kind: "verify-effect", result: "missing" });
      expect(pages[0]?.omitted).toContain(stored[0]?.sequence);
      expect(pages[0]?.pendingSequences).toEqual([stored[6]?.sequence, stored[8]?.sequence]);
      expect(pages[0]?.complete).toBe(false);
      return raw;
    }).pipe(Effect.provide(open()));

    // Reopen the same database and committed partial page with no surviving process state.
    yield* Effect.gen(function* () {
      const store = yield* EventStore.EventStoreV2;
      const sink = yield* EventSink.EventSinkV2;
      const replay = (raw: string) => Stream.runCollect(replayInventory(sink, thread, runId, raw));
      expect((yield* replay(before))[0]?.referencesVerified).toBe(true);
      yield* store.append({
        events: [
          ...Array.from({ length: 120 }, (_, i) =>
            messageUpdatedEvent(
              "progress-" + i,
              makeMessage(thread, MessageId.make("m-" + i), now, { runId }),
            ),
          ),
          turnItemUpdatedEvent("late", {
            ...tool,
            status: "completed",
            completedAt: now,
            output: "private".repeat(20000),
          }),
          {
            ...approval,
            id: EventId.make("approval-cancelled"),
            payload: { ...approval.payload, status: "cancelled", resolvedAt: now },
          },
          messageUpdatedEvent(
            "steer",
            makeMessage(thread, MessageId.make("late-input"), now, { role: "user", runId }),
          ),
        ],
      });
      expect(yield* Effect.flip(replay(before))).toBe("reconcile-stale-or-incomplete-inventory");
      yield* scanInventory(sink, thread, dir);
      const raw = yield* marker;
      const pages = yield* replay(raw);
      expect(pages).toHaveLength(2);
      expect(pages[0]?.ledger[7]?.kind).toBe("run.background-work-cancelled");
      expect(pages[1]?.turn[1]).toMatchObject({
        kind: "verify-effect",
        result: "oversized",
        id: pages[0]?.turn[2]?.id,
      });
      expect(pages[1]?.pendingSequences).toEqual([pages[1]?.turn[1]?.sequence]);
      expect(pages[1]?.binding.inputRevision).toBe(pages[1]?.cursor);
      expect(pages[1]?.referencesVerified).toBe(true);
      expect(pages[1]?.complete).toBe(false);
      for (const name of yield* fs.readDirectory(dir))
        expect(yield* fs.readFileString(path.join(dir, name))).not.toContain("private");
      let reads = 0;
      const changed = {
        stream: sink.stream,
        latestSequence: () =>
          sink
            .latestSequence({ threadId: thread })
            .pipe(Effect.map((sequence) => (++reads === 1 ? sequence : sequence + 1))),
      };
      expect(
        yield* Effect.flip(Stream.runCollect(replayInventory(changed, thread, runId, raw))),
      ).toBe("reconcile-new-input-or-history");
      const missing = {
        latestSequence: sink.latestSequence,
        stream: (range: Parameters<typeof sink.stream>[0]) =>
          sink.stream(range).pipe(Stream.filter((event) => event.event.id !== "call")),
      };
      expect(
        yield* Effect.flip(Stream.runCollect(replayInventory(missing, thread, runId, raw))),
      ).toBe("reconcile-source-or-history-changed");
    }).pipe(Effect.provide(open()));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

const enabled = { T3_SWITCH_SHADOW_NAMESPACE: "test", T3_SWITCH_SHADOW_LEADS: "private-source" };
const identity = (id: string) => ({ getEnvironmentId: Effect.succeed(EnvironmentId.make(id)) });

it.effect(
  "prepares available authorized text and marks previews, omissions and stale history",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "switch-content-" });
      const threadId = ThreadId.make("private-source");
      const other = ThreadId.make("private-other");
      const runId = RunId.make("private-interrupted");
      const now = DateTime.makeUnsafe("2027-01-01T00:00:00Z");
      const run = makeRun(threadId, runId, now, { status: "interrupted" });
      const message = makeMessage(threadId, run.userMessageId, now, {
        role: "user",
        runId,
        text: "private request",
        attachments: [
          {
            type: "image",
            id: "private-image",
            name: "private.png",
            sizeBytes: 3,
            mimeType: "image/png",
          },
        ],
      });
      const command = makeTurnItem(threadId, TurnItemId.make("command"), now, {
        type: "command_execution",
        input: "private input",
        output: "private result",
        ordinal: 2,
        runId,
      });
      const sink = yield* EventSink.EventSinkV2;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const ingestor = yield* ProviderEventIngestorV2;
      const normalize = (event: Parameters<typeof ingestor.normalize>[0]["event"]) =>
        ingestor.normalize({
          threadId,
          providerSessionId: ProviderSessionId.make("session"),
          providerInstanceId: modelSelection.instanceId,
          event,
        });
      const ingestItem = (turnItem: Parameters<typeof turnItemUpdatedEvent>[1]) =>
        normalize({ type: "turn_item.updated", driver: CODEX_DRIVER, turnItem });
      const large = "🧭".repeat(70_000);
      const forged = {
        ...command,
        id: TurnItemId.make("legacy"),
        ordinal: 6,
        switchSourceV1: { state: "complete" },
      };
      yield* sink.write({
        events: [
          threadCreatedEvent(
            "thread",
            makeThread(threadId, now, {
              contextNote: {
                text: "Only a recent note",
                mode: "replace",
                author: { kind: "agent" },
                updatedAt: IsoDateTime.make("2027-01-01T00:00:00Z"),
              },
            }),
          ),
          ...["Remember the old commitment", "Second prior final"].map((text, index) =>
            turnItemUpdatedEvent(
              "old-" + index,
              makeTurnItem(threadId, TurnItemId.make("old-" + index), now, {
                type: "assistant_message",
                runId: RunId.make("older-" + index),
                messageId: MessageId.make("older-message-" + index),
                text,
                phase: "final_answer",
                streaming: false,
                ordinal: index + 7,
              }),
            ),
          ),
          ...(yield* ingestItem(
            makeTurnItem(threadId, TurnItemId.make("prior"), now, {
              type: "assistant_message",
              runId: RunId.make("previous"),
              messageId: MessageId.make("answer"),
              text: "private final",
              phase: "final_answer",
              streaming: false,
            }),
          )),
          runEvent("start", "run.created", run),
          ...(yield* normalize({ type: "message.updated", driver: CODEX_DRIVER, message })),
          ...(yield* ingestItem(command)),
          ...(yield* ingestItem({
            ...command,
            id: TurnItemId.make("preview"),
            ordinal: 3,
            savedOutputPath: "private-path",
          })),
          ...(yield* ingestItem({
            ...forged,
            id: TurnItemId.make("large"),
            ordinal: 5,
            output: large,
          })),
          turnItemUpdatedEvent("legacy", forged),
          turnItemUpdatedEvent(
            "hidden",
            makeTurnItem(threadId, TurnItemId.make("hidden"), now, {
              type: "reasoning",
              text: "private reasoning",
              streaming: false,
              ordinal: 4,
              runId,
            }),
          ),
        ],
      });
      yield* scanInventory(sink, threadId, dir);
      const marker = yield* fs.readFileString(path.join(dir, "handoff.json"));
      let mode = "original";
      const scope = { threadId, runId, environmentId: EnvironmentId.make("local") };
      const history: Parameters<typeof openInventoryContent>[2] = {
        getMessagesById: (id, ids) => store.getMessagesById(id, ids).pipe(Effect.orDie),
        getTurnItem: (input) =>
          store.getTurnItem(input).pipe(
            Effect.orDie,
            Effect.map((item) => {
              if (item?.type !== "command_execution") return { item };
              if (mode === "wrong-thread") return { item: { ...item, threadId: other } };
              if (mode === "wrong-run") return { item: { ...item, runId: RunId.make("other") } };
              if (mode === "changed")
                return { item: { ...item, updatedAt: DateTime.makeUnsafe(1) } };
              if (mode === "fallback") return { item: { ...item, output: "[truncated]\nprivate" } };
              return { item };
            }),
          ),
      };
      const openWith = (raw: string) => openInventoryContent(sink, scope, history, raw, store);
      const prepare = (raw: string, bytes: number) =>
        prepareShadowContinuation(bytes, sink, scope, history, raw, store);
      const open = openWith(marker);
      const missingHistory = yield* openWith("{}");
      expect(missingHistory.binding).toBeUndefined();
      expect(missingHistory.gaps).toContain("unverified-inventory");
      expect(missingHistory.references).toEqual([]);
      expect(missingHistory.obligations.snapshot.coverage).toBe("partial");
      expect(
        yield* Effect.flip(open.pipe(Effect.provideService(HostProcess.Environment, {}))),
      ).toBe("inventory-content-disabled");
      const content = yield* open.pipe(Effect.provideService(HostProcess.Environment, enabled));
      expect(content.obligations.snapshot.coverage).toBe("partial");
      expect(content.obligations.snapshot.schedules).toBe("unavailable");
      const [, , prior, request, call, preview, shortened, legacy] = content.references;
      expect(content.references).toHaveLength(8);
      expect(
        yield* Effect.flip(
          open.pipe(Effect.provideService(ServerEnvironmentIdentity, identity("other"))),
        ),
      ).toBe("inventory-content-disabled");
      expect(yield* content.read(shortened!.sequence)).toMatchObject({
        kind: "stored-command",
        quality: "possibly shortened",
      });
      expect(yield* content.read(legacy!.sequence)).toMatchObject({
        kind: "stored-command",
        quality: "unverified",
      });
      expect(prior?.priorFinal).toBe(true);
      expect(request?.attachments?.[0]?.availability).toBe("unverified");
      const answer = yield* content.read(prior!.sequence);
      expect(answer.kind === "message" && Redacted.value(answer.text)).toBe("private final");
      const prompt = yield* content.read(request!.sequence);
      expect(prompt.kind === "message" && Redacted.value(prompt.text)).toBe("private request");
      const result = yield* content.read(call!.sequence);
      expect(result.kind === "stored-command" && Redacted.value(result.output)).toBe(
        "private result",
      );
      expect(encode([content.references, prompt, answer, result])).not.toContain("private");
      expect(yield* content.read(preview!.sequence)).toMatchObject({
        quality: "possibly shortened",
      });
      expect((yield* content.read(content.binding!.through)).kind).toBe("held");
      for (const scenario of ["wrong-thread", "wrong-run", "changed"]) {
        mode = scenario;
        expect((yield* content.read(call!.sequence)).kind).toBe("held");
      }
      mode = "fallback";
      expect(yield* content.read(call!.sequence)).toMatchObject({ quality: "possibly shortened" });
      const partial = yield* prepare(marker, 1600);
      expect(Redacted.value(partial.text)).toContain('Latest human input "private request"');
      expect(partial.kind).toBe("prepared");
      expect(partial.dispatch).toBe(false);
      expect(partial.shortened).toBeGreaterThan(0);
      expect(Redacted.value(partial.text)).toContain("private final");
      expect(Redacted.value(partial.text)).toContain("Second prior final");
      expect(Redacted.value(partial.text)).toContain("Remember the old commitment");
      expect(Redacted.value(partial.text)).toContain("Only a recent note");
      expect(Redacted.value(partial.text)).not.toContain("private-path");
      expect(Redacted.value(partial.text)).not.toContain("private reasoning");
      expect(encode(partial)).not.toContain("private");
      mode = "original";
      const steer = makeMessage(threadId, MessageId.make("steer"), now, {
        role: "user",
        runId,
        text: "Preserve the draft 🧭",
        createdAt: DateTime.makeUnsafe(now.epochMilliseconds + 1),
      });
      yield* sink.write({
        events: [
          messageUpdatedEvent("steering", steer),
          {
            type: "runtime-request.updated",
            id: EventId.make("approval"),
            threadId,
            runId,
            occurredAt: now,
            payload: {
              id: RuntimeRequestId.make("open"),
              nodeId: NodeId.make("root"),
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: now,
              resolvedAt: null,
            },
          },
        ],
      });
      const missing = yield* prepare("{}", 600);
      expect(missing.dispatch).toBe(false);
      expect(missing.bytes).toBeLessThanOrEqual(600);
      expect(Redacted.value(missing.text)).toContain("Preserve the draft");
      expect(Redacted.value(missing.text)).toContain("private request");
      expect(Redacted.value(missing.text)).toContain("Latest human input incomplete");
      expect(Redacted.value(missing.text)).not.toContain('Latest human input "');
      expect(missing.obligations.approvals).toMatchObject([{ action: "await-authorization" }]);
      const before = yield* sink.latestSequence({ threadId });
      yield* scanInventory(sink, threadId, dir);
      const recent = yield* fs.readFileString(path.join(dir, "handoff.json"));
      const small = yield* prepare(recent, 512);
      expect(small.omitted).toBeGreaterThan(0);
      expect(Redacted.value(small.text)).toContain("omitted");
      expect(Redacted.value(small.text)).not.toContain("Only a recent note");
      expect(Buffer.byteLength(Redacted.value(small.text))).toBeLessThanOrEqual(512);
      expect(Redacted.value(small.text)).toContain("Preserve the draft");
      expect(yield* sink.latestSequence({ threadId })).toBe(before);
      yield* sink.write({
        events: [
          {
            type: "runtime-request.updated",
            id: EventId.make("late-cancel"),
            threadId,
            runId,
            occurredAt: now,
            payload: {
              id: RuntimeRequestId.make("open"),
              nodeId: NodeId.make("root"),
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "cancelled",
              responseCapability: { type: "message" },
              createdAt: now,
              resolvedAt: now,
            },
          },
        ],
      });
      const after = yield* prepare(recent, 512);
      expect(after.obligations.approvals).toEqual([]);
      expect(after.dispatch).toBe(false);
      yield* sink.write({
        events: [messageUpdatedEvent("edit", { ...message, text: "private edit" })],
      });
      expect(yield* content.read(call!.sequence)).toMatchObject({ reason: "stale-inventory" });
      expect((yield* content.obligations.reconcile).current.gaps).toContain("stale-history");
      expect(content.complete).toBe(false);
      const statement = makeMessage(threadId, MessageId.make("statement"), now, {
        role: "assistant",
        runId,
        text: "Check the last receipt",
      });
      yield* sink.write({
        events: [
          messageUpdatedEvent("statement", statement),
          turnItemUpdatedEvent(
            "statement-item",
            makeTurnItem(threadId, TurnItemId.make("statement"), now, {
              type: "assistant_message",
              runId,
              messageId: statement.id,
              ordinal: 10,
              streaming: false,
              text: statement.text,
              phase: "commentary",
            }),
          ),
          turnItemUpdatedEvent(
            "only-item",
            makeTurnItem(threadId, TurnItemId.make("item-only"), now, {
              type: "assistant_message",
              runId,
              messageId: MessageId.make("only-item"),
              ordinal: 11,
              streaming: false,
              text: "Review the last invoice",
              phase: "commentary",
            }),
          ),
        ],
      });
      yield* sink.write({
        events: [messageUpdatedEvent("long-steer", { ...steer, text: "latest ".repeat(500) })],
      });
      const clipped = yield* prepare("{}", 400);
      expect(Redacted.value(clipped.text)).toContain("Latest human input incomplete");
      expect(clipped.bytes).toBeLessThanOrEqual(400);
      expect(Redacted.value(clipped.lookup).length).toBeGreaterThanOrEqual(5);
      yield* sink.write({ events: [messageUpdatedEvent("restore-steer", steer)] });
      const instruction = "Fix the token counter. Count the tokens.";
      yield* sink.write({
        events: [messageUpdatedEvent("benign", { ...message, text: instruction })],
      });
      expect(Redacted.value((yield* prepare("{}", 2048)).text)).toContain(instruction);
      const payloads = [
        "unsafeValue. That is the password.",
        "Passwords: unsafeValue",
        "secrets = unsafeValue",
        "API keys: unsafeValue",
        "cookies: unsafeValue",
        "credentials: unsafeValue",
        "access_key=unsafeValue",
        "accessToken=unsafeValue",
        '"clientSecret": "unsafeValue"',
        "dbPassword = unsafeValue",
        "tokens: [unsafeValue]",
        "API_TOKEN=unsafeValue",
        "password:\nunsafeValue",
        "secret is unsafeValue",
        "Bearer unsafeValue",
        "token counter=unsafeValue",
        "token unsafeValue",
      ];
      for (const [index, payload] of payloads.entries()) {
        yield* sink.write({
          events: [
            messageUpdatedEvent("edit-" + index, {
              ...message,
              text: instruction + " " + payload,
            }),
          ],
        });
        const draft = yield* prepare("{}", 2048);
        const body = Redacted.value(draft.text);
        expect(body.includes("unsafeValue")).toBe(false);
        expect(body.includes(instruction)).toBe(false);
        expect(body.split(statement.text)).toHaveLength(2);
        expect(body).toContain("Review the last invoice");
      }
      yield* sink.write({
        events: [
          turnItemUpdatedEvent(
            "missing-steer",
            makeTurnItem(threadId, TurnItemId.make("missing-steer"), now, {
              type: "user_message",
              messageId: MessageId.make("missing-steer"),
              ordinal: 12,
              runId,
              createdBy: "user",
              creationSource: "web",
              inputIntent: "steer",
              text: "Verify the correction",
              attachments: [],
            }),
          ),
        ],
      });
      yield* scanInventory(sink, threadId, dir);
      const absent = yield* prepare(yield* fs.readFileString(path.join(dir, "handoff.json")), 1024);
      expect(Redacted.value(absent.text)).toContain("Latest human input incomplete");
      expect(Redacted.value(absent.text)).not.toContain('Latest human input "');

      // Queuing came first, but promotion committed after the direct correction.
      const promoted = makeMessage(threadId, MessageId.make("promoted"), now, {
        role: "user",
        runId,
        text: "Use the promoted choice",
      });
      const committed = (input: typeof promoted, ordinal: number) =>
        turnItemUpdatedEvent(
          "commit-" + ordinal,
          makeTurnItem(threadId, TurnItemId.make("commit-" + ordinal), now, {
            type: "user_message",
            messageId: input.id,
            ordinal,
            runId,
            createdBy: "user",
            creationSource: "web",
            inputIntent: input === promoted ? "promoted_queued_to_steer" : "steer",
            text: input.text,
            attachments: [],
          }),
        );
      yield* sink.write({
        events: [
          messageUpdatedEvent("queued-earlier", promoted),
          committed(steer, 13),
          committed(promoted, 14),
        ],
      });
      const fallback = Redacted.value((yield* prepare("{}", 2048)).text);
      expect(fallback).toContain('Latest steering "Use the promoted choice"');
      expect(fallback.indexOf(steer.text)).toBeGreaterThanOrEqual(0);
      expect(fallback.indexOf(steer.text)).toBeLessThan(fallback.indexOf(promoted.text));
      const cut = yield* sink.latestSequence({ threadId });
      let reads = 0;
      const stale = yield* prepareShadowContinuation(
        512,
        {
          stream: sink.stream,
          latestSequence: () => Effect.succeed(cut + reads++),
        },
        scope,
        history,
        "{}",
        store,
      );
      expect(stale.stale).toBe(true);
      expect(Redacted.value(stale.text)).not.toContain("Latest steering");
      expect(Redacted.value(stale.text)).toContain("Latest human input incomplete");
      yield* sink.write({
        events: [
          messageUpdatedEvent(
            "missing-newer",
            makeMessage(threadId, MessageId.make("later"), now, {
              role: "user",
              runId,
              createdAt: DateTime.makeUnsafe(now.epochMilliseconds + 2),
            }),
          ),
        ],
      });
      const uncertain = Redacted.value((yield* prepare("{}", 512)).text);
      expect(uncertain).toContain("Latest human input incomplete");
      expect(uncertain).not.toContain("Latest steering");
      yield* sink.write({
        events: Array.from({ length: 32 }, (_, n) =>
          messageUpdatedEvent(
            "agent-" + n,
            makeMessage(threadId, MessageId.make("agent-" + n), now, {
              role: "user",
              runId,
              createdBy: "agent",
              creationSource: "mcp",
              createdAt: DateTime.makeUnsafe(now.epochMilliseconds + 10 + n),
            }),
          ),
        ),
      });
      yield* sink.write({
        events: [messageUpdatedEvent("original-again", { ...message, text: "Original request" })],
      });
      const hidden = Redacted.value((yield* prepare("{}", 512)).text);
      expect(hidden).toContain("Original request");
      expect(hidden).toContain("Latest human input incomplete");
      expect(hidden).not.toContain('Latest human input "');
    }).pipe(
      Effect.provide(layerTest.pipe(Layer.provide(NodeCrypto.layerSecureRandom))),
      Effect.provideService(HostProcess.Environment, enabled),
      Effect.provideService(ServerEnvironmentIdentity, identity("local")),
      Effect.scoped,
      Effect.provide(NodeServices.layer),
    ),
);

it.effect("finds work outside the event ledger and rechecks even at the same sequence", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("private-source");
    const now = DateTime.makeUnsafe("2027-01-01T00:00:00Z");
    const provider = makeProviderThread(threadId, ProviderThreadId.make("private-provider"), now, {
      pendingBackgroundTasks: [
        { kind: "command", taskId: "private-job", awaited: true },
        { kind: "monitor", taskId: "private-foreign", sourceThreadId: ThreadId.make("other") },
      ],
    });
    const run = makeRun(threadId, RunId.make("private-active"), now, {
      status: "running",
      providerThreadId: provider.id,
    });
    const queue = makeRun(threadId, RunId.make("private-queue"), now, {
      status: "queued",
      ordinal: 2,
      queueHeld: true,
      deliveryUncertain: true,
    });
    const prompt = makeMessage(threadId, queue.userMessageId, now, {
      runId: queue.id,
      role: "user",
      scheduledTaskId: ScheduledTaskId.make("private-schedule"),
    });
    yield* store.apply(
      threadCreatedEvent(
        "thread",
        makeThread(threadId, now, {
          reportTo: {
            threadId: ThreadId.make("private-owner"),
            on: "turn",
            boundAt: IsoDateTime.make("2027-01-01T00:00:00Z"),
          },
          activeProviderThreadId: provider.id,
          planUsageOnly: true,
        }),
      ),
    );
    yield* store.apply(providerThreadUpdatedEvent("provider", provider));
    yield* store.apply(runEvent("active", "run.created", run));
    yield* store.apply(runEvent("queue", "run.created", queue));
    yield* store.apply(messageUpdatedEvent("prompt", prompt));
    yield* store.apply(
      messageUpdatedEvent(
        "active-input",
        makeMessage(threadId, run.userMessageId, now, {
          runId: run.id,
          role: "user",
          creationSource: "server",
        }),
      ),
    );
    const child = {
      type: "subagent.updated",
      id: EventId.make("child"),
      threadId,
      runId: run.id,
      occurredAt: now,
      payload: {
        id: NodeId.make("private-task"),
        threadId,
        runId: run.id,
        parentNodeId: NodeId.make("root"),
        origin: "app_owned",
        createdBy: "agent",
        driver: CODEX_DRIVER,
        providerInstanceId: modelSelection.instanceId,
        providerThreadId: null,
        childThreadId: ThreadId.make("private-child"),
        nativeTaskRef: null,
        prompt: "private task",
        title: null,
        model: null,
        status: "running",
        result: null,
        startedAt: now,
        updatedAt: now,
        completedAt: null,
      },
    } as const;
    yield* store.apply(child);
    yield* store.apply({
      type: "runtime-request.updated",
      id: EventId.make("question"),
      threadId,
      occurredAt: now,
      payload: {
        id: RuntimeRequestId.make("private-question"),
        nodeId: NodeId.make("root"),
        providerTurnId: null,
        nativeRequestRef: null,
        kind: "user_input",
        status: "pending",
        responseCapability: { type: "message" },
        createdAt: now,
        resolvedAt: null,
      },
    });
    const sink = { latestSequence: () => Effect.succeed(7) };
    const view = yield* openObligations(sink, store, threadId, 7);
    expect(view.snapshot.jobs).toMatchObject([{ kind: "command", awaited: true }]);
    expect(view.snapshot.gaps).toContain("foreign-background-work");
    expect(view.snapshot.approvals).toMatchObject([{ action: "await-answer" }]);
    expect(view.snapshot.children).toMatchObject([{ active: true }]);
    expect(view.snapshot.work?.[0]).toMatchObject({
      held: true,
      delivery: "verify-before-retry",
      schedule: expect.any(String),
    });
    expect(view.snapshot.safeguards.planOnly).toBe(true);
    expect(encode(view.snapshot)).not.toContain("private");
    const draft = yield* prepareShadowContinuation(
      2048,
      { ...sink, stream: () => Stream.empty },
      { threadId, runId: run.id, environmentId: EnvironmentId.make("local") },
      {
        getMessagesById: () => Effect.succeed(new Map()),
        getTurnItem: () => Effect.die("no replay"),
      },
      "{}",
      { ...store, getPendingReportToRuns: () => Effect.succeed([run]) },
    );
    const body = Redacted.value(draft.text);
    expect(body).not.toContain('Latest human input "');
    expect(body).toContain("Latest human input incomplete");
    for (const [label, id] of [
      ["jobs", draft.obligations.jobs[0]!.id],
      ["children", draft.obligations.children![0]!.id],
      ["uncertain delivery", draft.obligations.work![0]!.id],
      ["pending reports", draft.obligations.pendingReports[0]!],
    ] as const)
      expect(body).toContain(label + " " + id.slice(0, 10));
    expect(body).not.toContain("private-job");
    expect((yield* view.reconcile).status).toBe("no-observed-change");
    yield* store.apply(messageUpdatedEvent("edit", { ...prompt, text: "changed" }));
    expect((yield* view.reconcile).status).toBe("changed");
    const beforeResult = yield* openObligations(sink, store, threadId, 7);
    yield* store.apply({
      ...child,
      id: EventId.make("late"),
      payload: {
        ...child.payload,
        status: "completed",
        result: "private result",
        completedAt: now,
        completionDelivery: { state: "claimed", observedByRunId: null },
      },
    });
    const late = yield* beforeResult.reconcile;
    expect(late.status).toBe("changed");
    expect(late.current.children).toMatchObject([
      { active: false, delivery: "claimed", result: "restricted" },
    ]);
    const beforeCancel = yield* openObligations(sink, store, threadId, 7);
    yield* store.apply(
      providerThreadUpdatedEvent("cancel", { ...provider, pendingBackgroundTasks: [] }),
    );
    const cancelled = yield* beforeCancel.reconcile;
    expect(cancelled.status).toBe("changed");
    expect(cancelled.current.jobs).toEqual([]);
    const inaccessible = yield* openObligations(
      sink,
      {
        ...store,
        getThreadShell: () =>
          Effect.fail(new ProjectionStore.ProjectionStoreReadError({ threadId })),
        getMessagesById: () => Effect.succeed(new Map()),
      },
      threadId,
      7,
    );
    expect(inaccessible.snapshot.gaps).toContain("background-unavailable");
    expect(inaccessible.snapshot.gaps).toContain("missing-or-ambiguous-input");
    expect(inaccessible.snapshot.approvals).toHaveLength(1);
    const interrupted = yield* Effect.exit(
      openObligations(
        sink,
        {
          ...store,
          getThreadShell: () => Effect.interrupt,
        },
        threadId,
        7,
      ),
    );
    expect(interrupted._tag).toBe("Failure");
  }).pipe(
    Effect.provide(
      ProjectionStore.layer.pipe(
        Layer.provide(NodeCrypto.layerDigest),
        Layer.provide(Sqlite.layerMemory),
      ),
    ),
    Effect.provideService(HostProcess.Environment, enabled),
    Effect.provideService(ServerEnvironmentIdentity, identity("local")),
    Effect.provide(NodeServices.layer),
  ),
);
