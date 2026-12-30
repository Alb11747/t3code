import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { IsoDateTime, MessageId, ProjectId, ScheduledTaskId, ThreadId } from "./baseSchemas.ts";
import { clampedPositiveInt, OrchestratorMcpEnvironmentTarget } from "./orchestratorMcp.ts";

export const MessageSearchAuthor = Schema.Literals([
  "user",
  "agent",
  "scheduled_task",
  "assistant",
]);
export const MessageSearchOrder = Schema.Literals(["oldest", "newest"]);

const MessageSearchTimestamp = Schema.String.check(
  Schema.isPattern(
    /^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,3})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/,
  ),
  Schema.makeFilter((value) => {
    const local = value.slice(0, 19);
    const wallTime = DateTime.make(`${local}Z`);
    const utc = DateTime.make(value);
    return (
      (Option.isSome(wallTime) &&
        DateTime.formatIso(wallTime.value).startsWith(local) &&
        Option.isSome(utc) &&
        DateTime.formatIso(utc.value).length === 24) ||
      "Expected a calendar timestamp within the four-digit UTC year range."
    );
  }),
).pipe(Schema.decodeTo(Schema.DateTimeUtcFromString));

export const MessageSearchParameters = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  threadId: Schema.optional(ThreadId),
  threadIds: Schema.optional(
    Schema.Array(ThreadId).annotate({
      description: "Exact thread IDs in one environment. Combines with threadId and projectId.",
    }),
  ),
  projectId: Schema.optional(ProjectId),
  authors: Schema.optional(Schema.Array(MessageSearchAuthor)),
  senderThreadId: Schema.optional(ThreadId),
  query: Schema.optional(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(500)).annotate({
      description: 'All words in any order. Use "double quotes" for an exact phrase.',
    }),
  ),
  since: Schema.optional(
    MessageSearchTimestamp.annotate({
      description:
        "Inclusive ISO timestamp with Z or an explicit offset and up to 3 fractional digits.",
    }),
  ),
  until: Schema.optional(
    MessageSearchTimestamp.annotate({
      description:
        "Exclusive ISO timestamp with Z or an explicit offset and up to 3 fractional digits.",
    }),
  ),
  order: Schema.optional(
    MessageSearchOrder.annotate({
      description:
        "Timestamp order. Defaults to newest with a query, oldest with dates alone. Cursors keep their order.",
    }),
  ),
  cursor: Schema.optional(Schema.String),
  limit: Schema.optional(clampedPositiveInt(100)),
  maxChars: Schema.optional(clampedPositiveInt(16000)),
});

const MessageSearchMatch = Schema.Struct({
  messageId: MessageId,
  threadId: ThreadId,
  projectId: ProjectId,
  threadTitle: Schema.String,
  link: Schema.String,
  author: MessageSearchAuthor,
  senderThreadId: Schema.optional(ThreadId),
  scheduledTaskId: Schema.optional(ScheduledTaskId),
  createdAt: IsoDateTime,
  text: Schema.String,
  citations: Schema.optional(
    Schema.Array(
      Schema.Struct({
        quote: Schema.String,
        /** The quote was cut, to nothing if no space was left. A separate field takes no `maxChars`. */
        quoteTruncated: Schema.optional(Schema.Boolean),
        comment: Schema.optional(Schema.String),
      }),
    ),
  ),
  truncated: Schema.Boolean,
});

export const MessageSearchSuccess = Schema.Struct({
  matches: Schema.Array(MessageSearchMatch),
  nextCursor: Schema.String,
  more: Schema.Boolean,
});
