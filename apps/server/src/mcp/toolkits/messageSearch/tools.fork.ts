import {
  MessageSearchParameters,
  MessageSearchSuccess,
} from "@t3tools/contracts/messageSearchMcp.fork";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as MessageSearch from "../../../orchestration-v2/MessageSearch.fork.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const MessageSearchTool = Tool.make("t3_message_search", {
  description:
    'Find messages across `threadId`, exact `threadIds` in one environment, a project, or all threads, including archived threads and subagents. Use `authors: ["user"]` for what a person wrote. Other authors are agent (another agent or T3 tools; `senderThreadId` narrows to one sender), scheduled_task, and assistant (the thread’s own agent). For history pass `since` and/or `until`; across a project or all threads, `authors` without assistant (e.g. `["user"]`) reads a fast time index, so leave assistant out when looking for instructions. A query matches all words in any order, double quotes mark exact phrases, and newest comes first by default. Historical results omit replies still streaming. In `citations`, the comment is what the person wrote about the quoted text. If `more`, even on an empty page, keep filters and pass `nextCursor` as `cursor`. To poll later arrivals in insertion order, start without query, dates or order.',
  parameters: MessageSearchParameters,
  success: MessageSearchSuccess,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    MessageSearch.MessageSearch,
  ],
})
  .annotate(Tool.Title, "Search messages by author")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true);

export const MessageSearchToolkit = Toolkit.make(MessageSearchTool);
