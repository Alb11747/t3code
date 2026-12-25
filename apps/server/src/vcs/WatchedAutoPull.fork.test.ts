import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { ProjectId } from "@t3tools/contracts/baseSchemas";
import { assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { watchedAutoPullProjects } from "./WatchedAutoPull.fork.ts";

const encodePayload = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const NOW = DateTime.makeUnsafe("2026-12-11T12:00:00.000Z");
const hoursAgo = (hours: number) => DateTime.formatIso(DateTime.subtract(NOW, { hours }));
const watchedLink = (source: string) => ({
  provider: "github",
  host: "github.com",
  owner: "o",
  repo: "r",
  number: 1,
  url: "https://github.com/o/r/pull/1",
  source,
  linkedAt: hoursAgo(100),
  snapshot: null,
  stack: null,
  watch: { startedAt: hoursAgo(100), headSha: null },
});

it.effect("background auto-pull keeps only projects with a recent thread or a watched PR", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(DateTime.toEpochMillis(NOW));
    const sql = yield* SqlClient.SqlClient;
    const threads = [
      { project: "recent", updated: 2 },
      { project: "stale", updated: 72 },
      { project: "watched", updated: 72, pullRequests: [watchedLink("agent")] },
      { project: "dismissed", updated: 72, pullRequests: [watchedLink("stack-dismissed")] },
      { project: "archived", updated: 1, archived: true },
      {
        project: "archived-watch",
        updated: 72,
        archived: true,
        pullRequests: [watchedLink("agent")],
      },
      { project: "deleted", updated: 1, deleted: true },
      { project: "opted-out", updated: 1 },
    ];
    for (const [index, thread] of threads.entries()) {
      const payload = yield* encodePayload({ pullRequests: thread.pullRequests ?? [] });
      const updatedAt = hoursAgo(thread.updated);
      yield* sql`
        INSERT INTO orchestration_v2_projection_threads (
          thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
          created_at, updated_at, archived_at, deleted_at, payload_json
        ) VALUES (
          ${`thread-${index}`}, ${thread.project}, 't', 'codex', 'full-access', 'default',
          ${updatedAt}, ${updatedAt}, ${thread.archived ? updatedAt : null},
          ${thread.deleted ? updatedAt : null}, ${payload}
        )
      `;
    }
    const projects = [...threads.map((thread) => thread.project), "no-threads"].map((id) => ({
      id: ProjectId.make(id),
    }));
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      defaultAutoPull: true,
      projectSettingsOverrides: { [ProjectId.make("opted-out")]: { defaultAutoPull: false } },
    };

    const kept = yield* watchedAutoPullProjects(projects, settings);
    assert.deepStrictEqual(
      kept.map((project) => project.id),
      ["recent", "watched"],
    );

    const all = yield* watchedAutoPullProjects(projects, {
      ...settings,
      autoPullWatchedOnly: false,
    });
    assert.deepStrictEqual(
      all.map((project) => project.id),
      projects.map((project) => project.id).filter((id) => id !== "opted-out"),
    );

    // A failed read pulls every auto-pull project rather than silently stopping pulls.
    yield* sql`DROP TABLE orchestration_v2_projection_threads`;
    const afterFailure = yield* watchedAutoPullProjects(projects, settings);
    assert.deepStrictEqual(afterFailure, all);
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);
