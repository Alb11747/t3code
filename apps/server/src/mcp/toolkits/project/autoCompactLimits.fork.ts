import {
  type DefaultAutoCompactLimits,
  MIN_PROJECT_AUTO_COMPACT_LIMIT,
  OrchestratorMcpFailure,
  type ProjectId,
  ProjectAutoCompactLimit,
  resolveProjectAutoCompactLimit,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as AgentSettings from "../../../agentSettings.fork.ts";
import { ServerSettingsService } from "../../../serverSettings.ts";

const Limit = Schema.optional(Schema.NullOr(ProjectAutoCompactLimit));

/** Fork: `t3_project_update` parameter; stored as the project's `defaultAutoCompactLimits` setting. */
export const ProjectAutoCompactLimitsParameter = Schema.optional(
  Schema.NullOr(Schema.Struct({ claudeAgent: Limit, codex: Limit })).annotate({
    description: `Default compaction threshold in tokens per provider for this project's threads that set none (at least ${MIN_PROJECT_AUTO_COMPACT_LIMIT}). Merged per provider; null removes one, or all.`,
  }),
);

export const ProjectAutoCompactLimitsResult = Schema.optional(
  Schema.Record(Schema.String, ProjectAutoCompactLimit),
);

/** Writes through the agent settings path: a JSON merge patch under the settings write lock. */
export const saveProjectAutoCompactLimits = Effect.fn("ProjectMcp.saveAutoCompactLimits")(
  function* (
    projectId: ProjectId,
    limits: {
      readonly claudeAgent?: number | null | undefined;
      readonly codex?: number | null | undefined;
    } | null,
  ) {
    yield* AgentSettings.update({
      projectSettingsOverrides: { [projectId]: { defaultAutoCompactLimits: limits } },
    }).pipe(
      Effect.mapError(
        (error) =>
          new OrchestratorMcpFailure({
            code:
              error._tag === "AgentSettingsError" && error.reason === "denied"
                ? "capability_denied"
                : error._tag === "AgentSettingsError"
                  ? "invalid_request"
                  : "orchestration_error",
            message: error.message,
          }),
      ),
    );
  },
);

/** The project's saved limits, or nothing when it has none. */
export const readProjectAutoCompactLimits = (projectId: ProjectId) =>
  ServerSettingsService.pipe(
    Effect.flatMap((service) => service.getSettings),
    Effect.map((settings): DefaultAutoCompactLimits | undefined => {
      const limits = Object.fromEntries(
        ["claudeAgent", "codex"].flatMap((driver) => {
          const limit = resolveProjectAutoCompactLimit(settings, projectId, driver);
          return limit === undefined ? [] : [[driver, limit] as const];
        }),
      );
      return Object.keys(limits).length === 0 ? undefined : limits;
    }),
  );
