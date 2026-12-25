// Fork: the startup and interval auto-pull loop fetches and pulls only watched projects: a thread
// updated within a day, or a watched pull request on one of its threads. Viewed projects still
// fetch through VcsStatusBroadcaster's status poll, which runs only while a client shows them.
import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ServerSettings } from "@t3tools/contracts/settings";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";

/** A thread updated this recently keeps its project's background pull running. */
const WATCHED_AUTO_PULL_RECENT_HOURS = 24;

/** On unless `autoPullWatchedOnly: false`, which pulls every auto-pull project as upstream does. */
const autoPullWatchedOnlyOf = (settings: Pick<ServerSettings, "autoPullWatchedOnly">) =>
  settings.autoPullWatchedOnly ?? true;

/**
 * The auto-pull projects among `projects` that something watches, or all of them when the setting
 * is off. A failed read keeps every project, so a database fault cannot silently stop pulls.
 */
export const watchedAutoPullProjects = Effect.fn("WatchedAutoPull.filter")(function* <
  P extends { readonly id: ProjectId },
>(projects: ReadonlyArray<P>, settings: ServerSettings) {
  const enabled = projects.filter(
    (project) => resolveProjectSettings(settings, project.id).settings.defaultAutoPull,
  );
  if (enabled.length === 0 || !autoPullWatchedOnlyOf(settings)) return enabled;
  // Optional so the startup hook adds no requirement; servers always run with a database.
  const sqlClient = yield* Effect.serviceOption(SqlClient.SqlClient);
  if (Option.isNone(sqlClient)) {
    yield* Effect.logWarning("No database to tell which projects are watched; pulling all of them");
    return enabled;
  }
  const sql = sqlClient.value;
  const since = DateTime.formatIso(
    DateTime.subtract(yield* DateTime.now, { hours: WATCHED_AUTO_PULL_RECENT_HOURS }),
  );
  return yield* Effect.gen(function* () {
    // Keep the pull request filter identical to migration 124's partial index WHERE, so this walks
    // only threads with pull requests, as the watch reactor's own sweep does. DISTINCT would make
    // SQLite scan the whole (project_id, updated_at) index instead.
    const watchedRows = yield* sql<{ readonly project_id: string }>`
      SELECT project_id
      FROM orchestration_v2_projection_threads
      WHERE deleted_at IS NULL
        AND (CASE WHEN json_valid(payload_json) THEN json_type(payload_json, '$.pullRequests[0]') END) IS NOT NULL
        AND archived_at IS NULL
        AND EXISTS (
          SELECT 1 FROM json_each(payload_json, '$.pullRequests') link
          WHERE json_type(link.value, '$.watch') = 'object'
            AND json_extract(link.value, '$.source') IS NOT 'stack-dismissed'
        )
    `;
    const watched = new Set<string>(watchedRows.map((row) => row.project_id));
    // One seek per project on the (project_id, updated_at) index.
    return yield* Effect.filter(enabled, (project) =>
      watched.has(project.id)
        ? Effect.succeed(true)
        : sql`
            SELECT 1 FROM orchestration_v2_projection_threads
            WHERE project_id = ${project.id}
              AND updated_at >= ${since}
              AND deleted_at IS NULL
              AND archived_at IS NULL
            LIMIT 1
          `.pipe(Effect.map((rows) => rows.length > 0)),
    );
  }).pipe(
    Effect.catch((cause) =>
      Effect.logWarning("Could not tell which projects are watched; pulling all of them", {
        cause,
      }).pipe(Effect.as(enabled)),
    ),
  );
});
