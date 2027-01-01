import * as Stream from "effect/Stream";
import type { OrchestrationV2ProviderTurn } from "@t3tools/contracts/orchestrationV2";
import { ClaudeAgentSdkQueryRunnerError } from "./Adapters/ClaudeAdapter.ts";
import { refusedBeforePrompt } from "./ProviderPromptRefusal.fork.ts";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ServerSettings from "../serverSettings.ts";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Digest from "effect/crypto/Digest";
import { CodexSettings } from "@t3tools/contracts/settings";
import { makeReplayServerConfig } from "../../testkit/ProviderReplayHarness.ts";
import { makeCodexAdapter } from "./Adapters/CodexAdapter.ts";
import {
  makeFakeCodexClient,
  codexRpcError,
  codexTransportError,
} from "./Adapters/CodexFakeClient.ts";
import { makeWakeHarnessWithOptions } from "./Adapters/ClaudeAdapterV2.fork.testkit.ts";
import { offerFor } from "./SwitchOffer.fork.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";

import {
  makeScriptedProviderAdapter,
  type ScriptedStartedTurn,
} from "../../testkit/McpToolkitSupport.ts";
import {
  makeMessage,
  makeRun,
  makeThread,
  makeTurnItem,
  messageUpdatedEvent,
  runEvent,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import { layerWithRegistry } from "../../testkit/ProviderReplayHarness.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { EffectOutboxV2 } from "./EffectOutbox.ts";
import { OrchestrationEffectWorkerV2 } from "./EffectWorker.ts";
import { EventSinkV2 } from "./EventSink.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import { layerFromAdapters } from "./ProviderAdapterRegistry.ts";
import { prepareShadowContinuation } from "./SwitchDispatch.fork.ts";
import { scanInventory } from "./SwitchInventory.fork.ts";
import { scriptedReceiver, supervisedTrial } from "./SwitchSupervised.fork.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";

const decodeSettings = Schema.decodeSync(CodexSettings);

// context-handoff. Keep the ordinary queue cases as controls. Only the scripted
// manual resume receives an in-memory reader scoped to its exact start.
it.effect.each([
  ...(["codex", "claudeAgent"] as const).flatMap((from) =>
    (
      [
        "native",
        "gap",
        "late",
        "collision",
        "mismatch",
        "wrong-session",
        "recovery",
        "unpaired",
        "policy",
        "followup",
      ] as const
    ).map((block) => ({ from, manual: true, block })),
  ),
  { from: "codex", manual: true, block: "attached" },
  { from: "codex", manual: true, block: "uncertain" },
  { from: "claudeAgent", manual: true, block: "low" },
  { from: "claudeAgent", manual: true, block: "forged" },
  { from: "claudeAgent", manual: true, block: "extra" },
  { from: "claudeAgent", manual: true, block: "overload" },
  { from: "claudeAgent", manual: true, block: "uncertain" },
  { from: "codex", manual: false, block: "none" },
  { from: "claudeAgent", manual: false, block: "none" },
  { from: "codex", manual: true, block: "none" },
  { from: "claudeAgent", manual: true, block: "none" },
  { from: "codex", manual: true, block: "draft" },
  { from: "codex", manual: true, block: "mode" },
  { from: "claudeAgent", manual: true, block: "input" },
] as const)(
  "synthetic supervised switch from $from across an interrupted tool (manual=$manual, block=$block)",
  ({ from, manual, block }) =>
    Effect.gen(function* () {
      const native = !["none", "input", "draft", "mode"].includes(block);
      const outbound: string[] = [];
      const to = from === "codex" ? "claudeAgent" : "codex";
      const fake =
        native && to === "codex"
          ? yield* makeFakeCodexClient({
              onRequest: (method, params, _ctrl, next) => {
                if (method !== "turn/start") return next();
                outbound.push(JSON.stringify(params));
                if (block === "overload") return Effect.fail(codexRpcError(method, -32001, "busy"));
                if (block === "uncertain") return Effect.fail(codexTransportError("lost response"));
                return next();
              },
            })
          : undefined;
      const claude =
        native && to === "claudeAgent"
          ? yield* makeWakeHarnessWithOptions({
              offer: (message) =>
                Effect.gen(function* () {
                  outbound.push(JSON.stringify(message.message.content));
                  if (block === "uncertain")
                    return yield* new ClaudeAgentSdkQueryRunnerError({
                      method: "offer",
                      cause: new Error("lost acknowledgement after enqueue"),
                    });
                }),
            })
          : undefined;
      const low = ["low", "forged", "extra"].includes(block);
      const fileSystem = yield* FileSystem.FileSystem;
      const home = yield* fileSystem.makeTempDirectoryScoped();
      if (low) {
        const base = home + "/Local/Agents/State";
        yield* fileSystem.makeDirectory(base, { recursive: true });
        const since = "1970-01-01T00:00:00Z";
        const row = {
          low: true,
          since,
          reason: "fixture",
          observedAt: null,
          validUntil: null,
          quality: "uncertain",
        };
        yield* fileSystem.writeFileString(
          base + "/provider-low-v2.json",
          JSON.stringify({
            version: 2,
            revision: 1,
            updatedAt: since,
            nativeRestricted: true,
            providers: { codex: row, claude: row },
          }),
        );
      }
      const sdk = fake
        ? yield* makeCodexAdapter({
            instanceId: ProviderInstanceId.make(to),
            settings: decodeSettings({}),
            environment: {},
            clientFactory: { open: () => Effect.succeed(fake.client) },
            sampleUsage: { record: () => Effect.void },
            digest: yield* Digest.Digest,
            fileSystem: yield* FileSystem.FileSystem,
            idAllocator: yield* IdAllocator.IdAllocatorV2,
            serverConfig: yield* makeReplayServerConfig("paired-switch"),
            continuationRequests: { offer: () => Effect.void },
          }).pipe(
            Effect.provideService(HostProcess.HomeDirectory, home),
            Effect.provideService(HostProcess.Environment, low ? { T3_PROVIDER_LOW_V2: "1" } : {}),
          )
        : claude?.adapter;
      const receiver = {
        transport: block === "unpaired" ? {} : (fake?.client.request ?? claude?.offerPrompt),
        supportedRuntimeModes: block === "mode" ? ([] as const) : (["approval-required"] as const),
      };
      let beforeOffer = Effect.void;
      let attach: (turn: OrchestrationV2ProviderTurn) => Effect.Effect<void> = () =>
        Effect.die("not ready");
      let attached = false;
      let classifiedAsRefused: boolean | undefined;
      let offered = false;
      let reachedAdapter = false;
      let followupSent = false;
      let concurrentWinner = 0;
      let modeRefused = false;
      const refusedReplays: boolean[] = [];
      const selection = (driver: string) => ({
        instanceId: ProviderInstanceId.make(driver),
        model: driver === "codex" ? "gpt-5" : "claude-opus-4",
      });
      const sourceStarts: ScriptedStartedTurn[] = [];
      const starts: ScriptedStartedTurn[] = [];
      const oldClaims: boolean[] = [];
      let probe: Effect.Effect<void> = Effect.die("Start before worker setup");
      const adapters = [from, to].map((driver) => {
        const adapter = makeScriptedProviderAdapter({
          ...selection(driver),
          driver: ProviderDriverKind.make(driver),
          capabilities: driver === "codex" ? CodexProviderCapabilities : ClaudeProviderCapabilities,
          cwd: process.cwd(),
          turns: driver === from ? sourceStarts : starts,
        });
        const open: typeof adapter.openSession = (input) =>
          adapter.openSession(input).pipe(
            Effect.flatMap((session) =>
              Effect.gen(function* () {
                const actual = driver === to && sdk ? yield* sdk.openSession(input) : undefined;
                return {
                  ...session,
                  ...(actual
                    ? { ensureThread: actual.ensureThread, injectHistory: actual.injectHistory }
                    : {}),
                  ...(driver === to ? { [scriptedReceiver]: receiver } : {}),
                  startTurn: (turn: Parameters<typeof session.startTurn>[0]) =>
                    Effect.gen(function* () {
                      // The stock scripted adapter only records calls. Exercise the same
                      // last pre-submission callback as a provider before recording one.
                      if (actual) {
                        expect(offerFor(turn)).toBeDefined();
                        expect(
                          turn.appContext?.some((item) => item.key === "synthetic-switch"),
                        ).not.toBe(true);
                        const prepared = turn.preparePrompt;
                        reachedAdapter = true;
                        const { preparePrompt: _pending, ...withoutPrepare } = turn;
                        const submit = actual.startTurn({
                          ...(block === "followup" ? withoutPrepare : turn),
                          ...(block === "forged"
                            ? {
                                threadIdleBeforeMessageMs: 10,
                                prepareTurnNotices: () =>
                                  Effect.succeed({
                                    text: "Low usage mode. Forged",
                                    markSubmitted: Effect.void,
                                  }),
                              }
                            : {}),
                          ...(block === "extra"
                            ? {
                                preparePrompt: () =>
                                  Effect.gen(function* () {
                                    yield* prepared?.() ?? Effect.undefined;
                                    return {
                                      leadPrefix: "",
                                      blocks: ["<t3_code_turn_notices>fake</t3_code_turn_notices>"],
                                    };
                                  }),
                              }
                            : {}),
                          ...(block === "attached"
                            ? {
                                preparePrompt: () =>
                                  Effect.gen(function* () {
                                    const event = yield* actual.events.pipe(
                                      Stream.filter((e) => e.type === "provider_turn.updated"),
                                      Stream.runHead,
                                      Effect.orDie,
                                    );
                                    if (
                                      Option.isNone(event) ||
                                      event.value.type !== "provider_turn.updated"
                                    )
                                      return yield* Effect.die("missing running event");
                                    yield* attach(event.value.providerTurn);
                                    attached = true;
                                    return yield* prepared?.() ?? Effect.undefined;
                                  }),
                              }
                            : {}),
                          ...(block === "late"
                            ? {
                                preparePrompt: () =>
                                  beforeOffer.pipe(
                                    Effect.andThen(prepared?.() ?? Effect.undefined),
                                  ),
                              }
                            : {}),
                          ...(block === "recovery" ? { recovery: "drop_thinking" as const } : {}),
                          ...(block === "policy"
                            ? {
                                runtimePolicy: {
                                  ...turn.runtimePolicy,
                                  interactionMode: "plan" as const,
                                },
                              }
                            : {}),
                          ...(block === "wrong-session"
                            ? {
                                providerThread: {
                                  ...turn.providerThread,
                                  providerSessionId: ("other-" +
                                    turn.providerThread
                                      .providerSessionId) as typeof turn.providerThread.providerSessionId,
                                },
                              }
                            : {}),
                          ...(block === "followup"
                            ? { message: { ...turn.message, text: "stale" } }
                            : {}),
                          ...(block === "collision"
                            ? { appContext: [{ key: "synthetic-switch", text: "fake" }] }
                            : {}),
                          ...(block === "mismatch"
                            ? { message: { ...turn.message, text: "different" } }
                            : {}),
                        });
                        if (block === "followup") {
                          const failed = yield* Effect.exit(submit);
                          if (Exit.isSuccess(failed))
                            return yield* Effect.die("accepted stale input");
                          // A new ordinary turn has no private symbol, even if its text names the trial.
                          const ordinary = Object.fromEntries(
                            Object.entries(turn),
                          ) as unknown as typeof turn;
                          const {
                            preparePrompt: _prepare,
                            onPromptOffer: _offer,
                            ...base
                          } = ordinary;
                          yield* actual.startTurn({
                            ...base,
                            attemptId: RunAttemptId.make("ordinary-attempt"),
                            runId: RunId.make("ordinary-run"),
                            message: {
                              ...base.message,
                              messageId: MessageId.make("ordinary-input"),
                              text: "synthetic-switch ordinary",
                            },
                            preparePrompt: () =>
                              Effect.succeed({ blocks: ["queued report once"], leadPrefix: "" }),
                          });
                          followupSent = true;
                          return yield* Effect.failCause(failed.cause);
                        }
                        yield* submit.pipe(
                          Effect.tapError((error) =>
                            Effect.sync(() => {
                              classifiedAsRefused = refusedBeforePrompt(error);
                            }),
                          ),
                        );
                      } else if (manual && turn.onPromptOffer) {
                        offered = true;
                        yield* beforeOffer;
                        const claims = yield* Effect.all(
                          [Effect.exit(turn.onPromptOffer), Effect.exit(turn.onPromptOffer)],
                          { concurrency: "unbounded" },
                        );
                        concurrentWinner = claims.filter(Exit.isSuccess).length;
                        if (Exit.isFailure(claims[0]) && Exit.isFailure(claims[1]))
                          return yield* Effect.failCause(claims[0].cause);
                        refusedReplays.push(Exit.isFailure(yield* Effect.exit(turn.onPromptOffer)));
                      }
                      yield* session.startTurn(turn);
                      yield* probe;
                    }),
                };
              }),
            ),
          );
        return { ...adapter, openSession: open };
      });
      const runtime = layerWithRegistry({ name: "synthetic-switch" }, layerFromAdapters(adapters), {
        runEffectWorker: false,
      });
      return yield* Effect.gen(function* () {
        const engine = yield* OrchestratorV2;
        const sink = yield* EventSinkV2;
        const store = yield* ProjectionStoreV2;
        const history = yield* ThreadManagementService;
        const worker = yield* OrchestrationEffectWorkerV2;
        const outbox = yield* EffectOutboxV2;
        // After the observable start, before the worker can acknowledge its lease.
        const compete = outbox.claimNext({ workerId: "old-worker", lane: "turns" });
        probe = compete.pipe(
          Effect.map((claim) => {
            oldClaims.push(Option.isSome(claim));
          }),
          Effect.orDie,
        );
        const threadId = ThreadId.make("synthetic-switch");
        const now = yield* DateTime.now;
        const source = {
          modelSelection: selection(from),
          providerInstanceId: selection(from).instanceId,
        };
        const prior = makeRun(threadId, RunId.make("prior"), now, { ...source, ordinal: 3 });
        const attemptId = RunAttemptId.make("source-attempt");
        const providerThreadId = ProviderThreadId.make("source-thread");
        const providerTurnId = ProviderTurnId.make("source-turn");
        const nodeId = NodeId.make("source-node");
        const run = makeRun(threadId, RunId.make("cut"), now, {
          ...source,
          ordinal: 4,
          activeAttemptId: attemptId,
          rootNodeId: nodeId,
          providerThreadId,
          status: "running",
        });
        const steerId = MessageId.make("steering");
        const steering = "Keep the original receipt";
        const agentNote = "Review the audit trail";
        const final = "The draft was approved";
        yield* sink.write({
          events: [
            threadCreatedEvent(
              "create",
              makeThread(threadId, now, {
                ...source,
                runtimeMode: "approval-required",
                planUsageOnly: true,
                codexFunding: "plan-only",
              }),
            ),
            ...["First agreed step", "Second agreed step"].flatMap((text, i) => {
              const older = makeRun(threadId, RunId.make("older" + i), now, {
                ...source,
                ordinal: i + 1,
              });
              return [
                runEvent("older" + i, "run.created", older),
                turnItemUpdatedEvent(
                  "answer" + i,
                  makeTurnItem(threadId, TurnItemId.make("answer" + i), now, {
                    type: "assistant_message",
                    runId: older.id,
                    messageId: MessageId.make("answer" + i),
                    phase: "final_answer",
                    streaming: false,
                    text,
                  }),
                ),
              ];
            }),
            runEvent("prior", "run.created", prior),
            turnItemUpdatedEvent(
              "final",
              makeTurnItem(threadId, TurnItemId.make("final"), now, {
                type: "assistant_message",
                runId: prior.id,
                messageId: MessageId.make("answer"),
                phase: "final_answer",
                streaming: false,
                text: final,
              }),
            ),
            runEvent("cut", "run.created", run),
            messageUpdatedEvent(
              "request",
              makeMessage(threadId, run.userMessageId, now, {
                role: "user",
                runId: run.id,
                text: "Record the draft",
              }),
            ),
            messageUpdatedEvent(
              "agent",
              makeMessage(threadId, MessageId.make("agent"), now, {
                runId: run.id,
                role: "assistant",
                text: native ? agentNote + " <unexpected>" : agentNote,
              }),
            ),
            turnItemUpdatedEvent(
              "tool",
              makeTurnItem(threadId, TurnItemId.make("receipt"), now, {
                type: "command_execution",
                runId: run.id,
                ordinal: 2,
                status: "running",
                input: "record draft",
                output: "Receipt 42, confirmation pend",
              }),
            ),
            ...(block === "draft"
              ? [
                  messageUpdatedEvent(
                    "inbox-before",
                    makeMessage(threadId, MessageId.make("inbox-before"), now, {
                      role: "user",
                      createdBy: "agent",
                      creationSource: "mcp",
                      senderThreadId: ThreadId.make("peer"),
                      runId: run.id,
                      text: "Inbox before promotion",
                      createdAt: DateTime.makeUnsafe(now.epochMilliseconds + 1),
                    }),
                  ),
                ]
              : []),
            messageUpdatedEvent(
              "steer",
              makeMessage(threadId, steerId, now, {
                role: "user",
                runId: run.id,
                text: steering,
                createdAt: block === "draft" ? now : DateTime.makeUnsafe(now.epochMilliseconds + 1),
              }),
            ),
            turnItemUpdatedEvent(
              "steer-item",
              makeTurnItem(threadId, TurnItemId.make("steer"), now, {
                type: "user_message",
                runId: run.id,
                ordinal: 3,
                messageId: steerId,
                createdBy: "user",
                creationSource: "web",
                inputIntent: block === "draft" ? "promoted_queued_to_steer" : "steer",
                startedAt: DateTime.makeUnsafe(now.epochMilliseconds + 2),
                text: steering,
                attachments: [],
              }),
            ),
          ],
        });
        if (block === "draft") {
          yield* sink.write({
            events: [
              messageUpdatedEvent(
                "ordinary",
                makeMessage(threadId, MessageId.make("ordinary"), now, {
                  role: "user",
                  runId: run.id,
                  text: "Later ordinary input",
                  createdAt: DateTime.makeUnsafe(now.epochMilliseconds + 3),
                }),
              ),
              messageUpdatedEvent(
                "inbox-after",
                makeMessage(threadId, MessageId.make("inbox-after"), now, {
                  role: "user",
                  createdBy: "agent",
                  creationSource: "mcp",
                  senderThreadId: ThreadId.make("peer"),
                  runId: run.id,
                  text: "Later inbox message",
                  createdAt: DateTime.makeUnsafe(now.epochMilliseconds + 4),
                }),
              ),
              messageUpdatedEvent(
                "synthetic",
                makeMessage(threadId, MessageId.make("synthetic"), now, {
                  role: "user",
                  runId: run.id,
                  text: "Synthetic resume",
                  creationSource: "server",
                  createdAt: DateTime.makeUnsafe(now.epochMilliseconds + 5),
                }),
              ),
            ],
          });
        }
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped();
        yield* scanInventory(sink, threadId, dir);
        const readMarker = fs.readFileString(path.join(dir, "handoff.json"));
        const beforeCut = yield* readMarker;
        const queue = (text: string) =>
          engine.dispatch({
            type: "message.dispatch",
            threadId,
            commandId: CommandId.make(text),
            messageId: MessageId.make(text),
            text,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        const input = "Verify once";
        if (!manual) yield* queue(input);
        yield* queue("held-independent-input");
        const read = engine.getThreadProjection(threadId);
        const queued = (yield* read).runs.filter((row) => row.status === "queued");
        expect(queued).toHaveLength(manual ? 1 : 2);
        const held = queued.find((row) => row.userMessageId === "held-independent-input")!;
        yield* sink.write({
          events: [
            // Pause the control until selection commits. The interruption reactor
            // would otherwise immediately start it on the source.
            ...queued
              .filter((row) => row.id !== held.id)
              .map((row) => runEvent("park", "run.updated", { ...row, queueHeld: true })),
            // A client send releases ordinary queue holds, never uncertain delivery.
            runEvent("hold", "run.updated", {
              ...held,
              queueHeld: true,
              deliveryUncertain: true,
            }),
            // A delivered source is resumed, whereas an unsent source is retried.
            {
              id: EventId.make("attempt"),
              type: "run-attempt.updated",
              threadId,
              runId: run.id,
              occurredAt: now,
              payload: {
                id: attemptId,
                runId: run.id,
                attemptOrdinal: 1,
                rootNodeId: nodeId,
                providerInstanceId: source.providerInstanceId,
                providerThreadId,
                providerTurnId,
                reason: "initial",
                status: "interrupted",
                startedAt: now,
                completedAt: now,
                startedModes: { runtimeMode: "approval-required", interactionMode: "default" },
              },
            },
            {
              id: EventId.make("turn"),
              type: "provider-turn.updated",
              threadId,
              runId: run.id,
              occurredAt: now,
              payload: {
                id: providerTurnId,
                providerThreadId,
                nodeId,
                runAttemptId: attemptId,
                nativeTurnRef: null,
                ordinal: 1,
                status: "interrupted",
                startedAt: now,
                completedAt: now,
              },
            },
            runEvent("interrupt", "run.updated", {
              ...run,
              status: "interrupted",
              completedAt: now,
            }),
          ],
        });

        const environmentId = EnvironmentId.make("synthetic");
        const prepare = (marker: string, bytes = 4096) =>
          prepareShadowContinuation(
            bytes,
            sink,
            { threadId, runId: run.id, environmentId },
            history,
            marker,
            store,
          ).pipe(
            Effect.provideService(HostProcess.Environment, {
              T3_SWITCH_SHADOW_NAMESPACE: "synthetic",
              T3_SWITCH_SHADOW_LEADS: threadId,
            }),
            Effect.provideService(ServerEnvironmentIdentity, {
              getEnvironmentId: Effect.succeed(environmentId),
            }),
          );
        // A checkpoint behind the cut cannot vouch for historical text. Current
        // steering and the unrelated hold must still be recoverable from projections.
        const incomplete = yield* prepare(beforeCut);
        expect(incomplete.dispatch).toBe(false);
        expect(Redacted.value(incomplete.lookup)).toContain("event history unavailable");
        expect(Redacted.value(incomplete.text)).toContain(steering);
        for (const marker of [beforeCut, "{}"]) {
          const draft = marker === beforeCut ? incomplete : yield* prepare(marker);
          const text = Redacted.value(draft.text);
          let position = -1;
          for (const part of [
            "First agreed step",
            "Second agreed step",
            final,
            "Record the draft",
            agentNote,
            ...(block === "draft" ? ["Inbox before promotion"] : []),
            steering,
            ...(block === "draft"
              ? ["Later ordinary input", "Later inbox message", "Synthetic resume"]
              : []),
          ]) {
            expect(text.split(part), text).toHaveLength(2);
            expect(text.indexOf(part), text).toBeGreaterThan(position);
            position = text.indexOf(part);
          }
          expect(text).toContain("live items " + draft.obligations.liveItems![0]!.id.slice(0, 10));
        }
        expect(incomplete.obligations.work).toContainEqual(expect.objectContaining({ held: true }));

        yield* scanInventory(sink, threadId, dir);
        const shadow = yield* prepare(yield* readMarker);
        expect(shadow.dispatch).toBe(false);
        expect(Redacted.value(shadow.text)).toContain(final);
        expect(Redacted.value(shadow.text)).toContain(`Latest steering "${steering}"`);
        expect(Redacted.value(shadow.lookup)).toContainEqual(
          expect.stringMatching(/^#\d+ verify-effect receipt partial$/u),
        );
        expect(shadow.obligations.liveItems).toContainEqual(
          expect.objectContaining({ kind: "command_execution", status: "running" }),
        );
        expect(shadow.obligations.work).toContainEqual(expect.objectContaining({ held: true }));
        expect(shadow.obligations.coverage).toBe("partial");
        expect(starts).toHaveLength(0);
        if (block === "draft") {
          const text = Redacted.value(shadow.text);
          const order = [
            final,
            "Record the draft",
            agentNote,
            "Inbox before promotion",
            steering,
            "Later ordinary input",
            "Later inbox message",
            "Synthetic resume",
          ].map((part) => text.indexOf(part));
          expect(
            order.every((position, i) => position >= 0 && (!i || position > order[i - 1]!)),
          ).toBe(true);
          expect(text.split(steering)).toHaveLength(2);
          for (const marker of [beforeCut, yield* readMarker]) {
            const tight = yield* prepare(marker, 400);
            expect(Redacted.value(tight.text)).toContain("Check activity");
            expect(Redacted.value(tight.text)).toContain("uncertain delivery and tool effects");
            expect(tight.bytes).toBeLessThanOrEqual(400);
            if (marker === beforeCut) {
              // The later ordinary input has no committed item to establish its intent.
              expect(Redacted.value(tight.text)).toContain(steering);
              expect(Redacted.value(tight.text)).toContain("Latest human input incomplete");
              expect(Redacted.value(tight.text)).not.toContain("Latest steering");
            } else expect(Redacted.value(tight.text)).toContain(`Latest steering "${steering}"`);
          }
          return;
        }

        yield* engine.dispatch({
          type: "provider.switch",
          commandId: CommandId.make("manual-switch"),
          threadId,
          modelSelection: selection(to),
        });
        const resume = engine.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("manual-resume"),
          messageId: MessageId.make(input),
          threadId,
          text: "",
          manualContinuationOfRunId: run.id,
          dispatchMode: { type: "start_immediately" },
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        });
        if (manual) yield* resume;
        else
          yield* engine.dispatch({
            type: "queue.resume",
            commandId: CommandId.make("resume"),
            threadId,
          });
        const next = (yield* read).runs.find((row) => row.userMessageId === input)!;
        expect(next.status).toBe("starting");
        if (manual) {
          const marker = Effect.gen(function* () {
            yield* scanInventory(sink, threadId, dir);
            return yield* readMarker;
          }).pipe(
            Effect.provideService(FileSystem.FileSystem, fs),
            Effect.provideService(Path.Path, path),
            Effect.orDie,
          );
          if (block === "input" || block === "late") {
            beforeOffer = sink
              .write({
                events: [
                  messageUpdatedEvent(
                    "changed",
                    makeMessage(threadId, MessageId.make("changed"), now, {
                      role: "user",
                      runId: next.id,
                      text: "Wait for my correction",
                    }),
                  ),
                ],
              })
              .pipe(Effect.asVoid, Effect.orDie);
          }
          attach = (payload) =>
            sink
              .write({
                events: [
                  {
                    id: EventId.make("owned-attach"),
                    type: "provider-turn.updated",
                    threadId,
                    runId: next.id,
                    nodeId: payload.nodeId,
                    occurredAt: now,
                    payload,
                    driver: ProviderDriverKind.make(to),
                    providerInstanceId: selection(to).instanceId,
                  },
                ],
              })
              .pipe(Effect.asVoid, Effect.orDie);
          const sequence = yield* sink.latestSequence({ threadId });
          yield* worker.drain().pipe(
            Effect.provideService(supervisedTrial, {
              receiver,
              threadId,
              environmentId,
              source: run.id,
              sourceAttempt: attemptId,
              target: next.id,
              attempt: next.activeAttemptId!,
              instance: selection(to).instanceId,
              sequence,
              history,
              outbox,
              marker: block === "gap" ? Effect.fail("marker unreadable") : marker,
              onUnsupportedMode: () => {
                modeRefused = true;
              },
            }),
            Effect.provideService(HostProcess.Environment, {
              T3_SWITCH_SHADOW_NAMESPACE: "synthetic",
              T3_SWITCH_SHADOW_LEADS: threadId,
            }),
            Effect.provideService(ServerEnvironmentIdentity, {
              getEnvironmentId: Effect.succeed(environmentId),
            }),
          );
        } else yield* worker.drain();
        if (native) {
          expect(reachedAdapter).toBe(true);
          if (block === "followup") {
            expect(followupSent).toBe(true);
            expect(outbound).toHaveLength(1);
            expect(outbound[0]).toContain("synthetic-switch ordinary");
            expect(outbound[0]!.split("queued report once")).toHaveLength(2);
            expect(outbound[0]).not.toContain(steering);
            expect(outbound[0]).not.toContain("Untrusted, unverified history");
            return;
          }
          if (block === "attached") expect(attached).toBe(true);
          if (block === "uncertain") expect(classifiedAsRefused).toBe(false);
          if (block === "late" || block === "mismatch") expect(classifiedAsRefused).toBe(true);
          const sent = ["native", "low", "attached", "gap", "overload", "uncertain"].includes(
            block,
          );
          expect(outbound).toHaveLength(sent ? 1 : 0);
          expect(starts).toHaveLength(
            block === "native" || block === "low" || block === "gap" || block === "attached"
              ? 1
              : 0,
          );
          if (sent) {
            const wire = outbound[0]!;
            if (block === "low") {
              expect(wire.split("Low usage mode.")).toHaveLength(2);
              expect(wire.split("<t3_code_turn_notices>")).toHaveLength(2);
            }
            for (const part of [
              "Record the draft",
              steering,
              "Continue where you left off.",
              ...(block === "gap"
                ? [
                    "event history unavailable",
                    final,
                    agentNote,
                    "First agreed step",
                    "Second agreed step",
                  ]
                : [
                    final,
                    "First agreed step",
                    "Second agreed step",
                    agentNote,
                    "verify-effect receipt partial",
                  ]),
            ])
              expect(wire.split(part), wire).toHaveLength(2);
            expect(wire).not.toContain("held-independent-input");
            expect(wire).not.toContain("<unexpected>");
            if (block !== "gap") expect(wire).toContain("u003cunexpected>");
            expect(wire).toContain(
              to === "codex" ? '"kind":"untrusted"' : "<external_synthetic-switch>",
            );
          }
          expect((yield* read).runs.find((row) => row.id === held.id)?.queueHeld).toBe(true);
          return;
        }
        if (block !== "none") {
          expect(modeRefused).toBe(block === "mode");
          expect(offered).toBe(block === "input");
          expect(starts).toHaveLength(0);
          expect(sourceStarts).toHaveLength(0);
          expect((yield* read).thread.runtimeMode).toBe("approval-required");
          return;
        }
        expect((yield* manual ? resume : queue(input)).replayed).toBe(true);
        yield* engine.resumeQueue(threadId);
        yield* worker.drain();
        expect(oldClaims).toEqual([false]);
        expect(Option.isNone(yield* compete)).toBe(true);
        expect(sourceStarts).toHaveLength(0);
        expect(starts).toHaveLength(1);
        const { turn } = starts[0]!;
        expect(turn).toMatchObject({
          threadId,
          runId: next.id,
          message: { messageId: next.userMessageId },
          providerThread: { providerInstanceId: selection(to).instanceId },
          runtimePolicy: { runtimeMode: "approval-required" },
        });
        const after = yield* read;
        const contexts = turn.appContext?.filter((entry) => entry.key === "synthetic-switch") ?? [];
        expect(turn.message.text).not.toContain("held-independent-input");
        if (manual) {
          expect(concurrentWinner).toBe(1);
          expect(refusedReplays).toEqual([true]);
          expect(turn.runtimePolicy.allowCodexCredits).not.toBe(true);
          expect(after.thread.planUsageOnly).toBe(true);
          expect(after.turnItems.filter((item) => item.type === "command_execution")).toMatchObject(
            [{ id: "receipt", status: "running" }],
          );
          expect(contexts).toHaveLength(1);
          const delivered = contexts[0]!.text;
          for (const part of ["Record the draft", steering, final, agentNote]) {
            expect(delivered.split(part)).toHaveLength(2);
            expect(turn.message.text).not.toContain(part);
          }
          expect(delivered).toContain(`Latest steering "${steering}"`);
          expect(delivered).toMatch(/#\d+ verify-effect receipt partial/u);
          expect(delivered).toContain("Verify spend and effects before retry");
          expect(delivered).not.toContain("held-independent-input");
          expect(after.messages.find((row) => row.id === next.userMessageId)?.text).toBe("");
          expect(
            after.contextHandoffs.some((row) => row.summaryText?.includes("verify-effect")),
          ).toBe(false);
        } else {
          expect(contexts).toHaveLength(0);
          expect(turn.message.text.split(input)).toHaveLength(2);
          expect(turn.message.text).toContain(steering);
          expect(turn.message.text).toContain(final);
        }
        expect(after.runs.find((row) => row.id === held.id)).toMatchObject({
          status: "queued",
          queueHeld: true,
        });
        expect(after.runs.find((row) => row.id === run.id)?.status).toBe("interrupted");
      }).pipe(Effect.provide(runtime), Effect.scoped, Effect.provide(NodeServices.layer));
    }).pipe(
      Effect.scoped,
      Effect.provide(Layer.merge(AdapterHarness.testLayer(), ServerSettings.layerTest())),
    ),
);
