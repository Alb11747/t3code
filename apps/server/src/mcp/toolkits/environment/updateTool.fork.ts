import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Tool from "effect/ai/Tool";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import { McpInvocationContext } from "../../McpInvocationContext.ts";

const Status = Schema.Struct({
  installedVersion: Schema.String,
  availableVersion: Schema.NullOr(Schema.String),
  status: Schema.String,
  checkedAt: Schema.optionalKey(Schema.NullOr(Schema.String)),
});

export const refused = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

export class AgentUpdate extends Context.Service<
  AgentUpdate,
  {
    readonly check: Effect.Effect<typeof Status.Type, OrchestratorMcpFailure>;
    readonly install: <R>(
      recheck: Effect.Effect<unknown, OrchestratorMcpFailure, R>,
    ) => Effect.Effect<typeof Status.Type, OrchestratorMcpFailure, R>;
  }
>()("t3/mcp/toolkits/environment/updateTool.fork/AgentUpdate") {}

export const UpdateTool = Tool.make("t3_update", {
  description:
    "Check or install T3 Code here. Successful install (live full-access/default) ends this turn. It resumes after restart if recovery is enabled and safe.",
  parameters: Schema.Struct({
    action: Schema.Literals(["check", "install"]),
    // A distinct schema keeps this local even when the caller supplies a target.
    environmentId: Schema.optional(EnvironmentId),
  }),
  dependencies: [AgentUpdate, McpInvocationContext, ThreadManagementService],
  success: Status,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
}).annotate(Tool.Destructive, true);
