import { assert, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RunAttemptId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EffectOutbox from "./EffectOutbox.ts";

const layer = EffectOutbox.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory));

// Regression: the hub exclusion once read a column the runs table doesn't have, so every wake
// before the first source refresh failed and woke nothing.
it.effect("wakes held Codex starts by instance and skips hub holds when asked", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const now = yield* DateTime.now;
    const later = DateTime.formatIso(DateTime.add(now, { hours: 1 }));
    const held = [
      { name: "native", instance: "codex", route: "native" },
      { name: "hub", instance: "codex", route: "hub" },
      { name: "other", instance: "codex-2", route: "native" },
      { name: "unproven", instance: "codex-3", route: null },
    ] as const;
    for (const [ordinal, run] of held.entries()) {
      const runId = RunId.make(`run:${run.name}`);
      const threadId = ThreadId.make(`thread:${run.name}`);
      const payload = JSON.stringify({
        codexUsageHold: {
          token: run.name,
          reason: "usage-limit",
          ...(run.route && { admissionContext: { route: run.route, sourceId: "hub1" } }),
        },
      });
      yield* sql`
        INSERT INTO orchestration_v2_projection_runs (
          run_id, thread_id, ordinal, provider, provider_thread_id, status, requested_at,
          completed_at, payload_json, provider_instance_id
        ) VALUES (
          ${runId}, ${threadId}, ${ordinal}, 'codex', NULL, 'starting', ${later}, NULL,
          ${payload}, ${ProviderInstanceId.make(run.instance)}
        )
      `;
      yield* outbox.enqueue([
        EffectOutbox.codexHoldStartEffect({
          threadId,
          runId,
          attemptId: RunAttemptId.make(`attempt:${run.name}`),
          token: run.name,
          nextCheckAt: later,
        }),
      ]);
    }
    const woken = sql<{ readonly effect_id: string }>`
      SELECT effect_id FROM orchestration_v2_effect_outbox
      WHERE available_at <= ${DateTime.formatIso(now)} ORDER BY effect_id
    `.pipe(
      Effect.map((rows) =>
        rows.map((row) => row.effect_id.replace("effect:codex-usage-hold:", "")),
      ),
    );

    yield* outbox.wakeCodexHolds(undefined, [ProviderInstanceId.make("codex")], { skipHub: true });
    assert.deepStrictEqual(yield* woken, ["native"]);
    const [hold, ...others] = yield* outbox.routerHolds!;
    assert.deepStrictEqual(others, []);
    assert.equal(hold?.source_id, "hub1");
    const revision = yield* outbox.codexWakeRevision;
    yield* sql`UPDATE orchestration_v2_effect_outbox SET status='running' WHERE effect_id=${hold!.effect_id}`;
    assert.isFalse(yield* outbox.recheckRouterHold!(hold!.effect_id));
    assert.equal((yield* outbox.routerHolds!)[0]?.status, "running");
    yield* sql`UPDATE orchestration_v2_effect_outbox SET status='pending' WHERE effect_id=${hold!.effect_id}`;
    assert.isTrue(yield* outbox.recheckRouterHold!(hold!.effect_id));
    assert.equal(yield* outbox.codexWakeRevision, revision);
    assert.deepStrictEqual(yield* woken, ["hub", "native"]);
    yield* sql`UPDATE orchestration_v2_effect_outbox SET available_at=${later} WHERE effect_id=${hold!.effect_id}`;
    yield* outbox.wakeCodexHolds(undefined, [ProviderInstanceId.make("codex")]);
    assert.deepStrictEqual(yield* woken, ["hub", "native"]);
    yield* outbox.wakeCodexHolds(undefined, undefined, { withContext: true });
    assert.deepStrictEqual(yield* woken, ["hub", "native", "other"]);
    yield* outbox.wakeCodexHolds();
    assert.deepStrictEqual(yield* woken, ["hub", "native", "other", "unproven"]);
  }).pipe(Effect.provide(layer)),
);
