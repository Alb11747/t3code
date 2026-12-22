import * as Schema from "effect/Schema";

import { TrimmedNonEmptyString } from "./baseSchemas.ts";

/** Fork: what an agent says about work it starts. Only the owner's work hook reads it. */
export const AgentWork = Schema.Struct({
  kind: Schema.Literals(["review", "plan", "implementation", "investigation", "other"]).annotate({
    description: "plan: also reviews of a plan.",
  }),
  importance: Schema.Literals(["low", "normal", "high"]),
  request: Schema.optional(
    TrimmedNonEmptyString.check(Schema.isMaxLength(500)).annotate({
      description: "Exact words of the user's message that asked for it.",
    }),
  ),
});
export type AgentWork = typeof AgentWork.Type;

export const OrchestratorMcpAgentWork = Schema.optional(
  AgentWork.annotate({
    description: "For the user's rules, which can refuse work on a model short of quota.",
  }),
);
