import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { RuntimeRequestId, TrimmedNonEmptyString } from "@t3tools/contracts/baseSchemas";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const Question = Schema.Struct({
  question: TrimmedNonEmptyString,
  header: Schema.optional(TrimmedNonEmptyString),
  options: Schema.optional(
    Schema.Array(
      Schema.Struct({
        label: TrimmedNonEmptyString,
        description: Schema.optional(TrimmedNonEmptyString),
      }),
    ),
  ),
  multiSelect: Schema.optional(Schema.Boolean),
});

/**
 * Codex loads tool descriptions on demand, so a later turn may see only the earlier result.
 */
export const OPEN_CARD_NEXT =
  "This card stays open until answered there. If the user answers in a message instead, pass this requestId as `withdraw` before you reply.";

/**
 * Fork: a question that does not hold the turn, for coordinators that must stay reachable.
 * Not `ask_question`: Antigravity has a tool of that name, which waits, and titles calls by it.
 */
const AskUserTool = Tool.make("t3_ask_user", {
  description:
    "Ask the user without waiting: posts a question card, marks the thread as needing input and returns a requestId at once. Keep working or end your turn. The answer arrives later as a user message. The user may see only the card, so give full context and put your recommended option first. The same question is not posted twice while it is open. `openRequestIds` are your other open cards. `withdraw` closes a card that is answered elsewhere, outdated or reworded. A delegated task names its open question in its result.",
  parameters: Schema.Struct({
    questions: Schema.optional(
      Schema.Array(Question).check(Schema.isMinLength(1), Schema.isMaxLength(4)),
    ),
    withdraw: Schema.optional(RuntimeRequestId),
  }),
  success: Schema.Struct({
    requestId: Schema.optional(RuntimeRequestId),
    openRequestIds: Schema.optional(Schema.Array(RuntimeRequestId)),
    next: Schema.optional(Schema.String),
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    SecureRandom.SecureRandom,
  ],
})
  .annotate(Tool.Title, "Ask the user a question")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients)
  // As send_to_user: agents do not look for a deferred tool and ask with one that waits.
  .annotate(Tool.Meta, { "anthropic/alwaysLoad": true });

export const QuestionToolkit = Toolkit.make(AskUserTool);
export type AskedQuestion = typeof Question.Type;
