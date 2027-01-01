import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";
import {
  makeMessage,
  makeRun,
  makeThread,
  runEvent,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as Receipts from "./CommandReceiptStore.ts";
import * as Outbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as Projection from "./ProjectionStore.ts";
import { SwitchReservationConflict } from "./SwitchFence.fork.ts";
import { heldQuota } from "./SwitchPending.fork.ts";
import {
  pendingSwitch,
  reservePendingSwitch,
  resolveSwitch,
  transitionSwitch,
} from "./SwitchClaim.fork.ts";
import { logicalTurn } from "./SwitchDispatch.fork.ts";

it.effect("keeps one pending owner through restart, invalidation and an uncertain send", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const file = path.join(yield* fs.makeTempDirectoryScoped(), "switch.sqlite");
    const open = (database = file) =>
      EventSink.layer.pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            EventStore.layer,
            Receipts.layer,
            Outbox.layer,
            Projection.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
          ),
        ),
        Layer.provideMerge(Sqlite.layerFromPath(database)),
      );
    const environmentId = EnvironmentId.make("local");
    const threadId = ThreadId.make("source");
    const runId = RunId.make("work");
    const now = Date.parse("2027-01-01T00:00:00Z");
    yield* TestClock.setTime(now);
    const at = yield* DateTime.now;
    const attemptId = RunAttemptId.make("pending");
    const token = EventId.make("usage-hold");
    const base = makeRun(threadId, runId, at, { status: "starting", activeAttemptId: attemptId });
    const context = {
      instanceId: base.providerInstanceId,
      model: base.modelSelection.model,
      sourceId: UsageLimitSourceId.make("hub"),
      sourceIdentity: "local-source",
      funding: "plan-only",
      generation: "g",
      route: "hub",
    } as const;
    const expiry = "2027-01-01T00:05:00Z";
    const hold = {
      token,
      reason: "usage-limit",
      resetAt: expiry,
      evidenceExpiresAt: expiry,
      admissionContext: context,
    } as const;
    const run = { ...base, codexUsageHold: hold };
    const advisory = {
      checkedAt: now,
      expiresAt: now + 60_000,
      retry: now + 3_600_000,
      worker: false,
      coordinator: false,
    };
    const reading = {
      status: "limited",
      route: "hub",
      context,
      evidenceExpiresAt: expiry,
      resetAt: expiry,
      switchAdvisory: advisory,
    } as const;
    const admission = Outbox.codexHoldStartEffect({
      threadId,
      runId,
      attemptId,
      token,
      nextCheckAt: "2027-01-01T00:00:00Z",
    });
    const expected = {
      binding: logicalTurn({ move: "m", epoch: "e", generation: "g" }, run.userMessageId),
      provider: "claude",
      owner: "private-account",
      originalInput: run.userMessageId,
      phase: "switch",
      disposition: "unsent",
      now,
      funding: "plan-only",
      stopped: false,
      blocked: false,
      enabled: true,
      revision: "selection",
      admission: {
        capable: true,
        tripped: false,
        fresh_headroom: true,
        revision: "r",
        generation: "g",
        expires_at: "2027-01-01T00:10:00Z",
      },
      account: {
        provider: "claude",
        owner: "private-account",
        observedAt: now,
        validUntil: now + 60_000,
        weeklyBp: 5000,
        shortBp: 5000,
        extraUsage: "off",
      },
    } as const;
    const plan = (sequence: number, retry = advisory.retry) => {
      const usage = { ...reading, switchAdvisory: { ...advisory, retry } };
      return {
        environmentId,
        threadId,
        runId,
        sequence,
        expected,
        reading: usage,
        revalidate: Effect.succeed({
          environmentId,
          threadId,
          runId,
          holdToken: token,
          reading: usage,
          expectedSwitchMs: 1000,
          exclusiveActiveOwner: true,
          permissionsPreserved: true,
          current: expected,
        } as const),
      };
    };
    const initial = yield* fs.makeTempDirectoryScoped();
    // A Claude model cooldown has the same displayed reason and can even
    // coincide with real account exhaustion. Neither transfers the worker lease.
    const claudeDb = path.join(initial, "claude.sqlite");
    const instanceId = ProviderInstanceId.make("claudeAgent");
    const modelSelection = { instanceId, model: "claude-opus-4" };
    const until = "2027-01-01T01:00:00Z";
    const waiting = {
      ...base,
      providerInstanceId: instanceId,
      modelSelection,
      startHeld: { attemptId, reason: "usage_limit" as const, until },
    };
    const usage = {
      status: "limited",
      resetAt: until,
      claudeSwitchAdvisory: {
        ...advisory,
        ...modelSelection,
        nativeSession: "native",
        sourceId: "hub",
        accountId: "a",
      },
    } as const;
    const destination = {
      ...expected,
      provider: "codex",
      account: { ...expected.account, provider: "codex" },
    } as const;
    const tryDisplay = (sequence: number) =>
      reservePendingSwitch({
        ...plan(sequence),
        expected: destination,
        reading: usage,
        revalidate: plan(sequence).revalidate.pipe(
          Effect.map((proof) => ({
            ...proof,
            current: destination,
            reading: usage,
          })),
        ),
      });
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const outbox = yield* Outbox.EffectOutboxV2;
      yield* sink.writeWithEffects({
        events: [
          threadCreatedEvent(
            "thread",
            makeThread(threadId, at, {
              planUsageOnly: true,
              providerInstanceId: instanceId,
              modelSelection,
            }),
          ),
          runEvent("run", "run.created", waiting),
        ],
        effects: [
          {
            id: "start",
            threadId,
            commandId: CommandId.make("start"),
            request: { type: "provider-turn.start", runId, attemptId },
          },
        ],
      });
      const seq = yield* sink.latestSequence({ threadId });
      expect(heldQuota(waiting, usage, now)).toBeUndefined();
      expect(
        yield* tryDisplay(seq).pipe(Effect.provideService(HostProcess.Environment, {})),
      ).toBeUndefined();
      expect(Option.getOrUndefined(yield* outbox.claimNext({ workerId: "normal" }))?.id).toBe(
        "start",
      );
      expect(yield* tryDisplay(seq)).toBeUndefined();
      expect(Option.isNone(yield* outbox.claimNext({ workerId: "competitor" }))).toBe(true);
    }).pipe(Effect.provide(open(claudeDb)));
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const outbox = yield* Outbox.EffectOutboxV2;
      expect(yield* outbox.reconcileAfterProcessLoss).toMatchObject({ cancelled: 1, requeued: 0 });
      expect(yield* tryDisplay(yield* sink.latestSequence({ threadId }))).toBeUndefined();
      yield* sink.write({
        events: [
          runEvent("stop", "run.updated", { ...waiting, status: "cancelled", completedAt: at }),
        ],
      });
      expect(yield* tryDisplay(yield* sink.latestSequence({ threadId }))).toBeUndefined();
      expect(yield* pendingSwitch(threadId)).toBeUndefined();
      expect(Option.isNone(yield* outbox.claimNext({ workerId: "restart" }))).toBe(true);
    }).pipe(Effect.provide(open(claudeDb)));
    // Crash after reportStartHold persists the slot wait but before the worker
    // can clear it. Only a replayed admission can finish waiting on this attempt.
    const slotDb = path.join(initial, "slot.sqlite");
    const slotHold = { attemptId, reason: "start_slots" as const, until: null };
    const report = (startHeld: typeof slotHold | null) =>
      Effect.gen(function* () {
        const sink = yield* EventSink.EventSinkV2;
        yield* sink.writeIfRunCurrent({
          threadId,
          runId,
          activeAttemptId: attemptId,
          expectedStatus: "starting",
          events: [runEvent(startHeld ? "wait" : "ready", "run.updated", { ...run, startHeld })],
        });
      });
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const outbox = yield* Outbox.EffectOutboxV2;
      yield* sink.writeWithEffects({
        events: [
          threadCreatedEvent("thread", makeThread(threadId, at, { planUsageOnly: true })),
          runEvent("run", "run.created", run),
        ],
        effects: [admission],
      });
      expect(Option.getOrUndefined(yield* outbox.claimNext({ workerId: "lost" }))?.id).toBe(
        admission.id,
      );
      yield* report(slotHold);
    }).pipe(Effect.provide(open(slotDb)));
    yield* Effect.gen(function* () {
      const store = yield* Projection.ProjectionStoreV2;
      const outbox = yield* Outbox.EffectOutboxV2;
      expect(yield* outbox.reconcileAfterProcessLoss).toEqual({ cancelled: 0, requeued: 1 });
      expect((yield* store.getRun(threadId, runId))?.startHeld).toEqual(slotHold);
      const replay = yield* outbox.claimNext({ workerId: "restart" });
      expect(Option.getOrUndefined(replay)).toMatchObject({
        id: admission.id,
        attemptCount: 2,
        request: admission.request,
      });
      expect(Option.isNone(yield* outbox.claimNext({ workerId: "standby" }))).toBe(true);
      yield* report(null);
      expect((yield* store.getRun(threadId, runId))?.startHeld).toBeNull();
    }).pipe(Effect.provide(open(slotDb)));
    // A separate database exercises the other race outcome.
    const releaseCase = Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const outbox = yield* Outbox.EffectOutboxV2;
      yield* sink.writeWithEffects({
        events: [
          threadCreatedEvent("thread", makeThread(threadId, at, { planUsageOnly: true })),
          runEvent("run", "run.created", run),
        ],
        effects: [admission],
      });
      const seq = yield* sink.latestSequence({ threadId });
      const claim = yield* reservePendingSwitch(plan(seq));
      expect(claim).toBeDefined();
      const selection = threadCreatedEvent(
        "manual",
        makeThread(threadId, at, { planUsageOnly: true }),
      );
      yield* sink.write({ events: [{ ...selection, type: "thread.model-selection-updated" }] });
      expect(yield* pendingSwitch(threadId)).toBeUndefined();
      expect(yield* transitionSwitch(claim!, "invalidate-unsent")).toBe(false);
      expect(Option.getOrUndefined(yield* outbox.claimNext({ workerId: "normal" }))?.id).toBe(
        admission.id,
      );
      expect(
        yield* reservePendingSwitch(plan(yield* sink.latestSequence({ threadId }))),
      ).toBeUndefined();
    });
    yield* releaseCase.pipe(Effect.provide(open(path.join(initial, "release.sqlite"))));
    const proof = {
      environmentId,
      threadId,
      runId,
      attemptId,
      holdToken: token,
      owner: expected.owner,
      revision: expected.revision,
      model: context.model,
      binding: expected.binding,
      exclusiveActiveOwner: true,
      outcome: "proven-unsent",
    } as const;
    const thread = makeThread(threadId, at, { planUsageOnly: true });
    const edit = (text: string) => ({
      ...threadCreatedEvent(text, thread),
      type: "message.updated" as const,
      payload: makeMessage(threadId, run.userMessageId, at, { role: "user", runId, text }),
    });
    const choice = {
      ...threadCreatedEvent("choice", thread),
      type: "thread.metadata-updated" as const,
      payload: { ...thread, pendingModelSelection: modelSelection },
    };
    for (const change of [
      "interrupt",
      "hold",
      "outage",
      "credit",
      "funding",
      "choice",
      "edit",
      "sent",
      "unsent",
    ]) {
      yield* Effect.gen(function* () {
        const sink = yield* EventSink.EventSinkV2;
        const store = yield* Projection.ProjectionStoreV2;
        const outbox = yield* Outbox.EffectOutboxV2;
        yield* sink.writeWithEffects({
          events: [
            threadCreatedEvent("thread", thread),
            runEvent("run", "run.created", run),
            edit("original"),
          ],
          effects: [admission],
        });
        const claim = yield* reservePendingSwitch(plan(yield* sink.latestSequence({ threadId })));
        if (!claim) return yield* Effect.die("missing reservation");
        const next = () =>
          outbox.claimNext({ workerId: "worker" }).pipe(Effect.map(Option.getOrUndefined));
        if (change === "sent" || change === "unsent") {
          const evidence = Effect.succeed({
            ...proof,
            outcome: change === "sent" ? ("proven-sent" as const) : ("proven-unsent" as const),
          });
          expect(yield* resolveSwitch(claim, evidence)).toBe(false);
          expect(yield* transitionSwitch(claim, "uncertain")).toBe(true);
          yield* sink.write({ events: [choice, edit("edited")] });
          expect(yield* resolveSwitch(claim, Effect.undefined)).toBe(false);
          for (const stale of [
            { ...proof, owner: "other" },
            { ...proof, holdToken: "other" },
            { ...proof, binding: { ...proof.binding, turn: "other" } },
            { ...proof, binding: { ...proof.binding, generation: "other" } },
          ])
            expect(yield* resolveSwitch(claim, Effect.succeed(stale))).toBe(false);
          expect(
            yield* resolveSwitch(claim, evidence).pipe(
              Effect.provideService(HostProcess.Environment, {}),
            ),
          ).toBe(false);
          expect(yield* next()).toBeUndefined();
          expect(yield* resolveSwitch(claim, evidence)).toBe(true);
          expect(yield* resolveSwitch(claim, evidence)).toBe(false);
          expect((yield* store.getThread(threadId)).pendingModelSelection).toEqual(modelSelection);
          expect(Option.getOrUndefined(yield* outbox.get(claim.id))?.status).toBe(
            change === "sent" ? "succeeded" : "cancelled",
          );
        } else if (change === "interrupt") {
          yield* sink.write({
            events: [
              runEvent("interrupt", "run.updated", {
                ...run,
                status: "interrupted",
                codexUsageHold: null,
                completedAt: at,
              }),
            ],
          });
          expect((yield* store.getRun(threadId, runId))?.status).toBe("interrupted");
        } else if (change === "hold" || change === "outage" || change === "credit") {
          const current = yield* store.getRun(threadId, runId);
          const patch =
            change === "credit"
              ? { allowCodexCredits: true as const }
              : {
                  status: "queued" as const,
                  queueHeld: true,
                  ...(change === "outage" ? { outageHeld: true as const } : {}),
                  queuePosition: 1,
                  activeAttemptId: null,
                  codexUsageHold: null,
                };
          if (change !== "credit") {
            const conflict = yield* Effect.flip(
              sink.write({
                events: [runEvent("invalid-hold", "run.updated", { ...current!, queueHeld: true })],
              }),
            );
            expect(conflict.cause).toBeInstanceOf(SwitchReservationConflict);
            expect(yield* next()).toBeUndefined();
          }
          yield* sink.write({
            events: [runEvent(change, "run.updated", { ...current!, ...patch })],
          });
          expect(yield* store.getRun(threadId, runId)).toMatchObject(patch);
        } else if (change === "funding") {
          yield* sink.write({
            events: [{ ...choice, payload: { ...thread, planUsageOnly: false } }],
          });
          expect((yield* store.getThread(threadId)).planUsageOnly).toBe(false);
        } else if (change === "choice") {
          yield* sink.write({ events: [choice] });
          expect((yield* store.getThread(threadId)).pendingModelSelection).toEqual(modelSelection);
        } else {
          yield* sink.write({ events: [edit("edited")] });
        }
        expect(yield* pendingSwitch(threadId), change).toBeUndefined();
        expect(yield* transitionSwitch(claim, "uncertain")).toBe(false);
        const records = yield* store.getThreadRecords(threadId, ["runs", "messages"]);
        expect(records.runs).toHaveLength(1);
        expect(records.messages.map((m) => m.text)).toEqual([
          ["edit", "sent", "unsent"].includes(change) ? "edited" : "original",
        ]);
        expect((yield* next())?.id).toBe(
          ["hold", "outage", "sent", "interrupt"].includes(change) ? undefined : admission.id,
        );
        expect(yield* next()).toBeUndefined();
      }).pipe(Effect.provide(open(path.join(initial, change + ".sqlite"))));
    }
    const sequence = yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      yield* sink.writeWithEffects({
        events: [
          threadCreatedEvent("thread", makeThread(threadId, at, { planUsageOnly: true })),
          runEvent("run", "run.created", run),
        ],
        effects: [admission],
      });
      const seq = yield* sink.latestSequence({ threadId });
      const first = plan(seq);
      expect(
        yield* reservePendingSwitch(first).pipe(Effect.provideService(HostProcess.Environment, {})),
      ).toBeUndefined();
      expect(
        yield* reservePendingSwitch({ ...first, revalidate: Effect.undefined }),
      ).toBeUndefined();
      expect(heldQuota(run, reading, now)).toBeDefined();
      expect(heldQuota(run, reading, advisory.expiresAt)).toBeUndefined();
      expect(
        heldQuota(run, { ...reading, context: { ...context, generation: "other" } }, now),
      ).toBeUndefined();
      expect(
        heldQuota(run, { ...reading, switchAdvisory: { ...advisory, retry: NaN } }, now),
      ).toBeUndefined();
      for (const candidate of [
        base,
        { ...run, queueHeld: true },
        { ...run, outageHeld: true as const },
        { ...run, codexUsageHold: { ...hold, reason: "paused" as const } },
        { ...run, codexUsageHold: { ...hold, admissionContext: { ...context, pin: "manual" } } },
        // Claude's delegate worker is still running for either kind of wait.
        { ...base, startHeld: { attemptId, reason: "usage_limit" as const, until: expiry } },
        { ...base, startHeld: { attemptId, reason: "provider_busy" as const, until: expiry } },
      ])
        expect(heldQuota(candidate, reading, now)).toBeUndefined();
      expect(yield* reservePendingSwitch(plan(seq, now + 600_000))).toBeUndefined();
      let reads = 0;
      expect(
        yield* reservePendingSwitch({
          ...first,
          revalidate: first.revalidate.pipe(
            Effect.map((proof) => ({
              ...proof,
              expectedSwitchMs: ++reads === 1 ? 1000 : 3_600_000,
            })),
          ),
        }),
      ).toBeUndefined();
      expect(reads).toBe(2);
      return seq;
    }).pipe(Effect.provide(open()));

    yield* TestClock.setTime(now + 10_000);
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      // A new observation survives a restart without resetting the first denial.
      const first = plan(sequence, now + 601_000);
      const winners = yield* Effect.all(
        [reservePendingSwitch(first), reservePendingSwitch(first)],
        { concurrency: 2 },
      );
      expect(winners.filter(Boolean)).toHaveLength(1);
      const store = yield* Projection.ProjectionStoreV2;
      expect(yield* store.canStartQueuedRun(threadId)).toBe(false);

      const conflict = yield* Effect.flip(
        sink.writeWithEffects({
          effects: [],
          events: [
            {
              ...threadCreatedEvent("stale-selection", makeThread(threadId, at)),
              type: "thread.model-selection-updated",
            },
            runEvent("stale", "run.updated", { ...run, status: "starting" }),
          ],
        }),
      );
      expect(conflict).toBeInstanceOf(EventSink.EventSinkWriteError);
      expect(conflict.cause).toBeInstanceOf(SwitchReservationConflict);
    }).pipe(Effect.provide(open()));

    yield* Effect.gen(function* () {
      const outbox = yield* Outbox.EffectOutboxV2;
      yield* outbox.reconcileAfterProcessLoss;
      const claim = yield* pendingSwitch(threadId);
      expect(claim).toMatchObject({
        disposition: "unsent",
        request: { ...expected.binding, runId, queuePosition: null, firstDeniedAt: now },
      });
      expect(JSON.stringify(claim)).not.toContain("private-");
      expect(Option.isNone(yield* outbox.claimNext({ workerId: "standby" }))).toBe(true);
      expect(yield* transitionSwitch(claim!, "uncertain")).toBe(true);
      expect(
        Exit.isFailure(
          yield* Effect.exit(
            outbox.enqueue([
              {
                id: "alternate",
                threadId,
                commandId: CommandId.make("alternate"),
                request: { type: "provider-runtime.continue", sourceRunId: runId },
              },
            ]),
          ),
        ),
      ).toBe(true);
    }).pipe(Effect.provide(open()));

    yield* Effect.gen(function* () {
      const outbox = yield* Outbox.EffectOutboxV2;
      yield* outbox.reconcileAfterProcessLoss;
      const claim = yield* pendingSwitch(threadId);
      expect(claim?.disposition).toBe("reconcile");
      expect(yield* transitionSwitch(claim!, "invalidate-unsent")).toBe(false);
      expect(yield* transitionSwitch(claim!, "uncertain")).toBe(false);
      expect(Option.isNone(yield* outbox.claimNext({ workerId: "restart" }))).toBe(true);
      const store = yield* Projection.ProjectionStoreV2;
      expect(yield* store.getRun(threadId, runId)).toMatchObject({
        status: "starting",
        activeAttemptId: attemptId,
      });
      const sink = yield* EventSink.EventSinkV2;
      yield* sink.write({
        events: [runEvent("stop", "run.updated", { ...run, status: "cancelled", completedAt: at })],
      });
      yield* outbox.enqueue([
        {
          id: "stop-children",
          threadId,
          commandId: CommandId.make("stop-children"),
          request: { type: "delegated-tasks.stop" },
        },
      ]);
      expect(Option.getOrUndefined(yield* outbox.claimNext({ workerId: "stop" }))?.id).toBe(
        "stop-children",
      );
      expect(yield* transitionSwitch(claim!, "invalidate-unsent")).toBe(false);
      yield* TestClock.adjust("1 day");
      expect((yield* pendingSwitch(threadId))?.disposition).toBe("reconcile");
      expect(yield* resolveSwitch(claim!, Effect.succeed(proof))).toBe(true);
      expect(Option.getOrUndefined(yield* outbox.get(admission.id))?.status).toBe("cancelled");
      expect((yield* store.getRun(threadId, runId))?.status).toBe("cancelled");
    }).pipe(Effect.provide(open()));
  }).pipe(
    Effect.provideService(HostProcess.Environment, {
      T3_SWITCH_SHADOW_NAMESPACE: "private",
      T3_SWITCH_SHADOW_LEADS: "source",
    }),
    Effect.provideService(ServerEnvironmentIdentity, {
      getEnvironmentId: Effect.succeed(EnvironmentId.make("local")),
    }),
    Effect.scoped,
    Effect.provide(NodeServices.layer),
  ),
);
