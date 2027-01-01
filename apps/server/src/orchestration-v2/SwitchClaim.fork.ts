import {
  CommandId,
  type EnvironmentId,
  type RunAttemptId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- opaque local IDs, as in SwitchDispatch.
import * as NodeCrypto from "node:crypto";
import { EffectOutboxV2 } from "./EffectOutbox.ts";
import { EventSinkV2 } from "./EventSink.ts";
import { ProjectionStoreReadError, ProjectionStoreV2 } from "./ProjectionStore.ts";
import { isRouterDelegateRun } from "./DelegatedRunOwner.fork.ts";
import { isRouterWorkerRun } from "./RouterWorkClass.fork.ts";
import type { UsageVerdict } from "../usage/ThreadUsageCheck.fork.ts";
import { CommandReceiptStoreV2 } from "./CommandReceiptStore.ts";
import { heldQuota, worthSwitching } from "./SwitchPending.fork.ts";
import { preflight } from "./SwitchDispatch.fork.ts";
import { switchScope } from "./SwitchProof.fork.ts";

const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));
const digest = (...parts: string[]) =>
  NodeCrypto.createHash("sha256").update(encode(parts)).digest("hex");
type Snapshot = Parameters<typeof preflight>[0];

interface PendingSwitch {
  environmentId: EnvironmentId;
  threadId: ThreadId;
  runId: RunId;
  sequence: number;
  expected: Snapshot;
  // Read ThreadUsageCheck.check with refresh and switchAdvisory before
  // entering the writer. Revalidation must be local and transaction-safe.
  reading: UsageVerdict;
  revalidate: Effect.Effect<
    | {
        environmentId: EnvironmentId;
        threadId: ThreadId;
        runId: RunId;
        holdToken: string;
        reading: UsageVerdict;
        expectedSwitchMs: number;
        exclusiveActiveOwner: true;
        permissionsPreserved: true;
        current: Snapshot;
      }
    | undefined
  >;
}

// The admission row remains pending in its original position. The new outbox
// row supersedes it in claimNext, even though it is newer. Both writers use
// SQLite's writer transaction, so a worker that leased it first always wins.
export const reservePendingSwitch = Effect.fnUntraced(function* (input: PendingSwitch) {
  const { environmentId, threadId, runId, expected } = input;
  const scope = (yield* switchScope)?.(threadId, environmentId);
  if (
    !expected.enabled ||
    expected.phase !== "switch" ||
    expected.provider !== "claude" ||
    !scope ||
    !Number.isSafeInteger(input.sequence) ||
    input.sequence < 0
  )
    return;
  const sink = yield* EventSinkV2;
  const store = yield* ProjectionStoreV2;
  const sql = yield* SqlClient.SqlClient;
  const { move, turn, epoch, generation } = expected.binding;
  const source = yield* store.getRun(threadId, runId);
  const acceptedAt = yield* DateTime.now;
  if (
    !source ||
    source.userMessageId !== expected.originalInput ||
    (yield* sink.latestSequence({ threadId })) !== input.sequence
  )
    return;
  const held = heldQuota(source, input.reading, acceptedAt.epochMilliseconds);
  if (!held || held.context.generation !== generation) return;
  const proofForHold = Effect.gen(function* () {
    const proof = yield* input.revalidate;
    if (
      !proof ||
      proof.exclusiveActiveOwner !== true ||
      proof.permissionsPreserved !== true ||
      proof.environmentId !== environmentId ||
      proof.threadId !== threadId ||
      proof.runId !== runId ||
      proof.holdToken !== held.token
    )
      return;
    const now = (yield* DateTime.now).epochMilliseconds;
    const fresh = heldQuota(source, proof.reading, now);
    if (
      !fresh ||
      fresh.checkedAt < held.checkedAt ||
      fresh.retry !== held.retry ||
      fresh.coordinator !== held.coordinator ||
      fresh.worker !== held.worker ||
      preflight(expected, { ...proof.current, now }).decision !== "shadow"
    )
      return;
    return { now, cost: proof.expectedSwitchMs };
  });
  const proof = yield* proofForHold;
  if (!proof) return;
  const receipts = yield* CommandReceiptStoreV2;
  const key = digest(environmentId, threadId, epoch, runId, held.attemptId, held.token);
  const observation = CommandId.make("switch-denial:" + key);
  // Use the first verified observation of this exact hold. Never backdate
  // from requestedAt, a preview deadline or a previous paused interval.
  const recorded = yield* receipts.insertIfAbsent({
    commandId: observation,
    threadId,
    commandType: "provider-switch.denied",
    acceptedAt,
    resultSequence: input.sequence,
    status: "accepted",
    error: null,
  });
  let firstDeniedAt = acceptedAt.epochMilliseconds;
  if (!recorded) {
    const prior = Option.getOrUndefined(yield* receipts.getByCommandId(observation));
    if (
      prior?.threadId !== threadId ||
      prior.commandType !== "provider-switch.denied" ||
      prior.status !== "accepted"
    )
      return;
    firstDeniedAt = prior.acceptedAt.epochMilliseconds;
  }
  if (!worthSwitching(held.retry, firstDeniedAt, proof.now, proof.cost)) return;
  const commandId = CommandId.make("switch-hold:" + digest(environmentId, held.token));
  const id = "switch:" + key;
  const admissionId = "effect:codex-usage-hold:" + held.token;
  const validatePlan = Effect.gen(function* () {
    const pending = yield* sql<{ effect_id: string; matches: number }>`
      SELECT effect_id, (status = 'pending' AND effect_type = 'provider-turn.admit'
        AND lease_owner IS NULL AND json_extract(payload_json, '$.runId') = ${runId}
        AND json_extract(payload_json, '$.attemptId') = ${held.attemptId}
        AND json_extract(payload_json, '$.codexHoldToken') = ${held.token}) AS matches
      FROM orchestration_v2_effect_outbox WHERE thread_id = ${threadId}
        AND status IN ('pending', 'running') AND effect_type <> 'peer-report-to.deliver'
      LIMIT 2
    `;
    if (
      pending.length !== 1 ||
      pending[0]?.effect_id !== admissionId ||
      pending[0].matches !== 1 ||
      (yield* sink.latestSequence({ threadId })) !== input.sequence
    )
      return false;
    const { thread, runs, runtimeRequests } = yield* store.getThreadRecords(
      threadId,
      ["runs", "runtimeRequests"],
      {
        runStatuses: ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES,
        runtimeRequestStatuses: ["pending"],
      },
    );
    const shell = yield* store.getThreadShell(threadId);
    const run = runs.find((r) => r.id === runId);
    if (
      !shell ||
      shell.latestRunStopRequested ||
      shell.startHeld ||
      !shell.planUsageOnly ||
      thread.deletedAt !== null ||
      thread.archivedAt !== null ||
      thread.pendingModelSelection ||
      thread.accountChoice ||
      thread.modelSelection.model !== held.context.model ||
      thread.providerInstanceId !== held.context.instanceId ||
      (thread.routerCoordinator === true) !== held.coordinator ||
      thread.codexFunding === "allow-credits" ||
      thread.codexQuotaWait === "return-error" ||
      runtimeRequests.length ||
      runs.some((r) => r.id !== runId && r.status !== "queued") ||
      !run ||
      run.activeAttemptId !== held.attemptId ||
      run.userMessageId !== expected.originalInput ||
      run.codexUsageHold?.token !== held.token ||
      run.queuePosition !== source.queuePosition ||
      !heldQuota(run, input.reading, (yield* DateTime.now).epochMilliseconds)
    )
      return false;
    const delegate = yield* isRouterDelegateRun(store, thread, run);
    if (delegate) return false;
    const worker = yield* isRouterWorkerRun(
      (messageIds) =>
        store
          .getThreadRecords(threadId, ["messages"], { messageIds })
          .pipe(Effect.map((records) => records.messages)),
      thread,
      (yield* store.getTurnStartContext(threadId, runId)).runs,
      run,
      delegate,
    );
    const fresh = yield* proofForHold;
    return (
      worker === held.worker &&
      !!fresh &&
      worthSwitching(held.retry, firstDeniedAt, fresh.now, fresh.cost)
    );
  }).pipe(Effect.mapError((cause) => new ProjectionStoreReadError({ threadId, cause })));
  const result = yield* sink
    .commitCommand({
      commandId,
      threadId,
      acceptedAt,
      commandType: "provider-switch.reserve",
      events: [],
      validatePlan,
      effects: [
        {
          id,
          commandId,
          threadId,
          request: {
            type: "provider-switch.reserve",
            runId,
            queuePosition: source.queuePosition ?? null,
            move,
            turn,
            epoch,
            generation,
            firstDeniedAt,
            sourceDigest: digest(
              scope,
              key,
              expected.owner,
              expected.revision,
              held.context.model,
              generation,
            ),
          },
        },
      ],
    })
    .pipe(Effect.catchTags({ EventSinkPlanStaleError: () => Effect.undefined }));
  return result?.committed ? { id, threadId } : undefined;
});

// Restart lookup requires no original prompt, request ID or history. Never infer
// that a missing or undecodable record is permission to send.
export const pendingSwitch = Effect.fnUntraced(function* (threadId: ThreadId) {
  const sql = yield* SqlClient.SqlClient;
  const outbox = yield* EffectOutboxV2;
  const [row] = yield* sql<{ effect_id: string }>`
    SELECT effect_id FROM orchestration_v2_effect_outbox
    WHERE thread_id = ${threadId} AND status = 'pending'
      AND effect_type = 'provider-switch.reserve' LIMIT 1
  `;
  if (!row) return;
  const effect = Option.getOrUndefined(yield* outbox.get(row.effect_id));
  if (
    effect?.status !== "pending" ||
    effect.threadId !== threadId ||
    effect.request.type !== "provider-switch.reserve"
  )
    return;
  return {
    id: effect.id,
    threadId,
    request: effect.request,
    disposition: effect.attemptCount === 0 ? ("unsent" as const) : ("reconcile" as const),
  };
});

// Record uncertainty before any future external send. This is a one-way fence,
// never permission to send. No lease expiry or restart converts it to unsent.
// Releasing only removes our fence, so a newer Stop, reorder or selection wins.
export const transitionSwitch = Effect.fnUntraced(function* (
  claim: { id: string; threadId: ThreadId },
  action: "invalidate-unsent" | "uncertain",
) {
  const sql = yield* SqlClient.SqlClient;
  const outbox = yield* EffectOutboxV2;
  const now = DateTime.formatIso(yield* DateTime.now);
  const release = action === "invalidate-unsent";
  const rows = yield* sql`
    UPDATE orchestration_v2_effect_outbox
    SET updated_at = ${now}, ${
      release ? sql`status = 'cancelled', completed_at = ${now}` : sql`attempt_count = 1`
    }
    WHERE effect_id = ${claim.id} AND thread_id = ${claim.threadId}
      AND effect_type = 'provider-switch.reserve' AND status = 'pending' AND attempt_count = 0
    RETURNING effect_id
  `;
  if (release && rows.length) yield* outbox.signalCancellations([claim.id]);
  return rows.length === 1;
});

// Only the existing exclusive owner may attest an external outcome. The proof
// must come from its authoritative record, never from elapsed time or absence.
// No provider calls or activation path. Reconcile the local outbox only.
interface SwitchResolution {
  environmentId: EnvironmentId;
  threadId: ThreadId;
  runId: RunId;
  attemptId: RunAttemptId;
  holdToken: string;
  owner: string;
  revision: string;
  model: string;
  binding: Snapshot["binding"];
  exclusiveActiveOwner: true;
  outcome: "proven-sent" | "proven-unsent";
}

export const resolveSwitch = Effect.fnUntraced(function* (
  claim: { id: string; threadId: ThreadId },
  revalidate: Effect.Effect<SwitchResolution | undefined>,
) {
  const sql = yield* SqlClient.SqlClient;
  const { id, threadId } = claim;
  return yield* sql.withTransaction(
    Effect.gen(function* () {
      const current = yield* pendingSwitch(threadId);
      if (current?.id !== id || current.disposition !== "reconcile") return false;
      const proof = yield* revalidate;
      if (
        proof?.exclusiveActiveOwner !== true ||
        proof.threadId !== threadId ||
        (proof.outcome !== "proven-sent" && proof.outcome !== "proven-unsent")
      )
        return false;
      const { environmentId, runId, attemptId, holdToken, owner, revision, model, binding } = proof;
      const scope = (yield* switchScope)?.(threadId, environmentId);
      const request = current.request;
      const key = digest(environmentId, threadId, binding.epoch, runId, attemptId, holdToken);
      if (
        !scope ||
        id !== "switch:" + key ||
        request.runId !== runId ||
        request.epoch !== binding.epoch ||
        request.move !== binding.move ||
        request.turn !== binding.turn ||
        request.generation !== binding.generation ||
        request.sourceDigest !== digest(scope, key, owner, revision, model, binding.generation)
      )
        return false;
      const now = DateTime.formatIso(yield* DateTime.now);
      const sent = proof.outcome === "proven-sent";
      const rows = yield* sql`
        UPDATE orchestration_v2_effect_outbox
        SET status = ${sent ? "succeeded" : "cancelled"}, updated_at = ${now}, completed_at = ${now}
        WHERE thread_id = ${threadId} AND effect_id = ${id}
          AND effect_type = 'provider-switch.reserve' AND status = 'pending' AND attempt_count = 1
        RETURNING effect_id
      `;
      if (!rows.length) return false;
      // Never restore a stopped admission or replay an input proven sent.
      const admissionId = "effect:codex-usage-hold:" + holdToken;
      yield* sql`
        UPDATE orchestration_v2_effect_outbox
        SET status = 'cancelled', updated_at = ${now}, completed_at = ${now}
        WHERE thread_id = ${threadId} AND effect_id = ${admissionId}
          AND effect_type = 'provider-turn.admit' AND status = 'pending'
          AND (${sent ? 1 : 0} = 1 OR NOT EXISTS (
            SELECT 1 FROM orchestration_v2_projection_runs r
            WHERE r.thread_id = ${threadId} AND r.run_id = ${runId} AND r.status = 'starting'
              AND json_extract(r.payload_json, '$.activeAttemptId') = ${attemptId}
              AND json_extract(r.payload_json, '$.codexUsageHold.token') = ${holdToken}
          ))
      `;
      return true;
    }),
  );
});
