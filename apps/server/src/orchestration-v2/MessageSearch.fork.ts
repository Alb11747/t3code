import {
  IsoDateTime,
  MessageId,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  MessageSearchAuthor as MessageAuthor,
  MessageSearchOrder,
  MessageSearchParameters,
  MessageSearchSuccess,
} from "@t3tools/contracts/messageSearchMcp.fork";
import {
  assistantCitationsToPlainText,
  collectAssistantCitations,
} from "@t3tools/shared/assistantCitations";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlSchema from "effect/sql/SqlSchema";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";

import { withoutWebhookUrlToken } from "../scheduledTasks/webhookUrlToken.ts";
import { messageSearchText, nonPlaceholderMessageCondition } from "./messageSearchIndex.ts";

type MessageAuthor = typeof MessageAuthor.Type;

export class MessageSearchError extends Schema.TaggedError<MessageSearchError>()(
  "MessageSearchError",
  {
    reason: Schema.Literals(["invalid_cursor", "query"]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.reason === "invalid_cursor"
      ? "The cursor is not one this search returned."
      : "Message search failed.";
  }
}

/**
 * A place in the messages table's insertion order. Rowids are not durable (VACUUM may renumber
 * them), so the message id anchors the place and the rowid is only the fallback when that
 * message is gone. `from` resumes at the anchor itself, for a message still being written.
 */
const CursorPosition = Schema.Struct({
  v: Schema.Literal(1),
  rowid: Schema.Int,
  id: Schema.NullOr(Schema.String),
  from: Schema.optional(Schema.Boolean),
});
type CursorPosition = typeof CursorPosition.Type;
const CURSOR_PREFIX = "msg1.";
const decodeCursorJson = Schema.decodeUnknownOption(Schema.fromJsonString(CursorPosition));

const encodeCursor = (position: CursorPosition) =>
  CURSOR_PREFIX + Buffer.from(JSON.stringify(position)).toString("base64url");

const decodeCursor = (cursor: string) =>
  cursor.startsWith(CURSOR_PREFIX)
    ? decodeCursorJson(Buffer.from(cursor.slice(CURSOR_PREFIX.length), "base64url").toString())
    : decodeCursorJson(undefined);

const TimeKey = Schema.Struct({ createdAt: IsoDateTime, messageId: MessageId });
const TimeCursor = Schema.Struct({
  order: MessageSearchOrder,
  after: Schema.NullOr(TimeKey),
});
const TIME_CURSOR_PREFIX = "msg2.";
const decodeTimeCursor = Schema.decodeUnknownOption(Schema.fromJsonString(TimeCursor));
const encodeTimeCursor = (position: typeof TimeCursor.Type) =>
  TIME_CURSOR_PREFIX + Buffer.from(JSON.stringify(position)).toString("base64url");

// Payload rows searched per page across threads. One thread reads through its own index.
const SCAN_WINDOW_ROWS = 20_000;
/** Created in ProjectionIndexes.fork.ts; partial on `role = 'user'`. */
const USER_TIME_INDEX = "fork_messages_user_created_idx";

const authorSql = `CASE
  WHEN messages.role = 'assistant' THEN 'assistant'
  WHEN json_extract(messages.payload_json, '$.scheduledTaskId') IS NOT NULL THEN 'scheduled_task'
  WHEN COALESCE(json_extract(messages.payload_json, '$.createdBy'), 'user') = 'user' THEN 'user'
  ELSE 'agent'
END`;

const TokenList = Schema.fromJsonString(Schema.Array(Schema.String));
const SearchScope = Schema.Struct({
  threadIds: Schema.NullOr(TokenList),
  projectId: Schema.NullOr(ProjectId),
});
const CandidateFilters = Schema.Struct({
  ...SearchScope.fields,
  roles: TokenList,
  authors: TokenList,
  senderThreadId: Schema.NullOr(ThreadId),
  query: Schema.NullOr(Schema.String),
  limit: Schema.Number,
});
const CandidatesRequest = Schema.Struct({
  ...CandidateFilters.fields,
  after: Schema.Number,
  through: Schema.Number,
  threadId: Schema.NullOr(ThreadId),
});
const TimeRange = Schema.Struct({
  since: Schema.NullOr(IsoDateTime),
  until: Schema.NullOr(IsoDateTime),
  ...TimeCursor.fields,
});
const TimeWindowRequest = Schema.Struct({
  ...TimeRange.fields,
  ...SearchScope.fields,
  userTime: Schema.Boolean,
});
const TimeCandidatesRequest = Schema.Struct({
  ...CandidateFilters.fields,
  ...TimeRange.fields,
  threadId: Schema.NullOr(ThreadId),
  through: Schema.NullOr(TimeKey),
  userTime: Schema.Boolean,
});
const CandidateRow = Schema.Struct({
  rowid: Schema.Number,
  messageId: MessageId,
  threadId: ThreadId,
  projectId: ProjectId,
  threadTitle: Schema.String,
  author: MessageAuthor,
  senderThreadId: Schema.NullOr(ThreadId),
  scheduledTaskId: Schema.NullOr(ScheduledTaskId),
  createdAt: IsoDateTime,
  unfinished: Schema.Number,
  text: Schema.NullOr(Schema.String),
});
const RowRef = Schema.Struct({ rowid: Schema.Number, messageId: Schema.String });

type MessageSearchInput = Omit<
  typeof MessageSearchParameters.Type,
  "environmentId" | "limit" | "maxChars"
> & {
  readonly limit: number;
  readonly maxChars: number;
};

type MessageSearchMatch = Omit<(typeof MessageSearchSuccess.Type)["matches"][number], "link">;

export interface MessageSearchResult {
  readonly matches: ReadonlyArray<MessageSearchMatch>;
  /** Pass back as `cursor` to continue in the same order. */
  readonly nextCursor: string;
  /** True when more stored messages remain to read now; false when caught up. */
  readonly more: boolean;
}

export class MessageSearch extends Context.Service<
  MessageSearch,
  {
    readonly search: (
      input: MessageSearchInput,
    ) => Effect.Effect<MessageSearchResult, MessageSearchError>;
  }
>()("t3/orchestration-v2/MessageSearch.fork/MessageSearch") {}

const rolesFor = (authors: ReadonlyArray<MessageAuthor>) => [
  ...new Set(authors.map((author) => (author === "assistant" ? "assistant" : "user"))),
];

/** A cut inside a surrogate pair would leave half an emoji. */
const truncate = (text: string, maxChars: number) => {
  if (text.length <= maxChars) return { text, truncated: false };
  const last = text.charCodeAt(maxChars - 1);
  const end = last >= 0xd800 && last <= 0xdbff ? maxChars - 1 : maxChars;
  return { text: text.slice(0, end), truncated: true };
};

const formatMatch = (row: typeof CandidateRow.Type, maxChars: number): MessageSearchMatch => {
  const source = row.text ?? "";
  const preview = truncate(withoutWebhookUrlToken(assistantCitationsToPlainText(source)), maxChars);
  let remaining = maxChars;
  let truncated = preview.truncated;
  const take = (text: string) => {
    const part = truncate(withoutWebhookUrlToken(text), remaining);
    remaining -= part.text.length;
    truncated ||= part.truncated;
    return part.text;
  };
  // Reserve space for every user comment before spending the remaining budget on quoted text.
  const excerpts = collectAssistantCitations(source).map(({ citation }) => ({
    text: withoutWebhookUrlToken(citation.text),
    quote: "",
    comment: citation.comment === undefined ? undefined : take(citation.comment),
  }));
  // Shortest first, so what a short quote leaves over goes to the longer ones.
  excerpts
    .toSorted((left, right) => left.text.length - right.text.length)
    .forEach((excerpt, index) => {
      const share = Math.floor(remaining / (excerpts.length - index));
      excerpt.quote = truncate(excerpt.text, share).text;
      remaining -= excerpt.quote.length;
    });
  const citations = excerpts.flatMap(({ text, quote, comment }) => {
    const quoteTruncated = quote.length < text.length;
    truncated ||= quoteTruncated;
    return text || comment
      ? [
          {
            quote,
            ...(quoteTruncated ? { quoteTruncated } : {}),
            ...(comment === undefined ? {} : { comment }),
          },
        ]
      : [];
  });
  return {
    messageId: row.messageId,
    threadId: row.threadId,
    projectId: row.projectId,
    threadTitle: row.threadTitle,
    author: row.author,
    ...(row.senderThreadId === null ? {} : { senderThreadId: row.senderThreadId }),
    ...(row.scheduledTaskId === null ? {} : { scheduledTaskId: row.scheduledTaskId }),
    createdAt: row.createdAt,
    text: preview.text,
    truncated,
    ...(citations.length === 0 ? {} : { citations }),
  };
};

/** @public */
export const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const anchorRowid = SqlSchema.findAll({
    Request: Schema.Struct({ messageId: Schema.String }),
    Result: Schema.Struct({ rowid: Schema.Number }),
    execute: ({ messageId }) => sql`
      SELECT rowid FROM orchestration_v2_projection_messages WHERE message_id = ${messageId}
    `,
  });

  const lastRow = SqlSchema.findAll({
    Request: Schema.Void,
    Result: RowRef,
    execute: () => sql`
      SELECT rowid, message_id AS "messageId" FROM orchestration_v2_projection_messages
      ORDER BY rowid DESC LIMIT 1
    `,
  });

  const lastAtOrBefore = SqlSchema.findAll({
    Request: Schema.Struct({ rowid: Schema.Number }),
    Result: RowRef,
    execute: ({ rowid }) => sql`
      SELECT rowid, message_id AS "messageId" FROM orchestration_v2_projection_messages
      WHERE rowid <= ${rowid}
      ORDER BY rowid DESC LIMIT 1
    `,
  });

  const timeSource = sql`FROM orchestration_v2_projection_threads AS threads
    CROSS JOIN orchestration_v2_projection_messages AS messages
      ON messages.thread_id = threads.thread_id
    INNER JOIN projection_projects AS projects
      ON projects.project_id = threads.project_id`;
  // Without a thread list, walk user-role messages in time order instead of seeking every thread
  // and sorting each one's range. Queries using it must say `messages.role = 'user'`.
  const userTimeMessages = sql`orchestration_v2_projection_messages AS messages
    INDEXED BY ${sql.literal(USER_TIME_INDEX)}`;
  const userTimeSource = sql`FROM ${userTimeMessages}
    CROSS JOIN orchestration_v2_projection_threads AS threads
      ON threads.thread_id = messages.thread_id
    INNER JOIN projection_projects AS projects
      ON projects.project_id = threads.project_id`;
  const scopedThreads = ({ threadIds, projectId }: typeof SearchScope.Encoded) =>
    sql`threads.deleted_at IS NULL
      AND projects.deleted_at IS NULL
      ${threadIds === null ? sql`` : sql`AND threads.thread_id IN (SELECT value FROM json_each(${threadIds}))`}
      ${projectId === null ? sql`` : sql`AND threads.project_id = ${projectId}`}`;

  const selectCandidates = (
    request: typeof CandidateFilters.Encoded,
    range: ReturnType<typeof sql.literal>,
    orderBy: ReturnType<typeof sql.literal>,
    includeUnfinished: boolean,
    payloadGuard?: ReturnType<typeof sql.literal>,
    source = timeSource,
  ) => {
    const terms =
      request.query === null ? [] : (request.query.match(/"[^"]+"|[^\s"]+/g) ?? [request.query]);
    const textMatches = sql.and(
      terms.map((term) => {
        const value = term.length > 2 && term.startsWith('"') ? term.slice(1, -1) : term;
        // Only existence matters. SQLite can skip counting UTF-8 characters for byte offsets.
        return sql`instr(CAST(lower(${messageSearchText(sql)}) AS BLOB), CAST(lower(${value}) AS BLOB)) > 0`;
      }),
    );
    const roleMatches = sql`messages.role IN (SELECT value FROM json_each(${request.roles}))`;
    // Reject excluded roles before reading text, then skip author and placeholder JSON on misses.
    const guard =
      payloadGuard === undefined
        ? undefined
        : sql`${payloadGuard} AND ${roleMatches} AND ${textMatches}`;
    const matches = sql`
      ${guard === undefined ? sql`${roleMatches} AND` : sql``}
      ${sql.literal(authorSql)} IN (SELECT value FROM json_each(${request.authors}))
      AND (${request.senderThreadId} IS NULL
        OR json_extract(messages.payload_json, '$.senderThreadId') = ${request.senderThreadId})
      AND (
        ${includeUnfinished ? sql`unfinished OR` : sql`NOT unfinished AND`} (
          ${guard === undefined ? sql`${textMatches} AND` : sql``} ${nonPlaceholderMessageCondition(sql)}
        )
      )`;
    return sql`
      SELECT
        messages.rowid AS rowid,
        messages.message_id AS "messageId",
        messages.thread_id AS "threadId",
        threads.project_id AS "projectId",
        threads.title AS "threadTitle",
        ${sql.literal(authorSql)} AS author,
        json_extract(messages.payload_json, '$.senderThreadId') AS "senderThreadId",
        json_extract(messages.payload_json, '$.scheduledTaskId') AS "scheduledTaskId",
        messages.created_at AS "createdAt",
        (messages.streaming = 1 AND EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs AS runs
          WHERE runs.run_id = messages.run_id
            AND runs.status IN ('preparing', 'queued', 'starting', 'running', 'waiting')
        )) AS unfinished,
        json_extract(messages.payload_json, '$.text') AS text
      ${
        includeUnfinished
          ? sql`FROM orchestration_v2_projection_messages AS messages
            INNER JOIN orchestration_v2_projection_threads AS threads
              ON threads.thread_id = messages.thread_id
            INNER JOIN projection_projects AS projects
              ON projects.project_id = threads.project_id`
          : source
      }
      WHERE ${range} AND ${scopedThreads(request)}
        AND ${guard === undefined ? matches : sql`CASE WHEN ${guard} THEN ${matches} ELSE 0 END`}
      ORDER BY ${orderBy}
      LIMIT ${request.limit}
    `;
  };

  // The live cursor stops at an unfinished message so a caller can pick it up after it finishes.
  const candidates = SqlSchema.findAll({
    Request: CandidatesRequest,
    Result: CandidateRow,
    execute: (request) =>
      selectCandidates(
        request,
        request.threadId === null
          ? sql`messages.rowid > ${request.after} AND messages.rowid <= ${request.through}`
          : // Unary + keeps SQLite on the thread index instead of a rowid range over all threads.
            sql`messages.thread_id = ${request.threadId}
              AND +messages.rowid > ${request.after} AND +messages.rowid <= ${request.through}`,
        sql.literal("messages.rowid"),
        true,
      ),
  });

  const timeOrder = (order: typeof MessageSearchOrder.Type) =>
    sql.literal(
      order === "newest"
        ? "messages.created_at DESC, messages.message_id DESC"
        : "messages.created_at, messages.message_id",
    );
  const timeRange = (
    { since, until, order, after }: typeof TimeRange.Encoded,
    through: typeof TimeKey.Encoded | null,
  ) => {
    // A competing scalar bound can make SQLite seek to the original window edge on every page.
    const lowerTime = (order === "oldest" ? after : through)?.createdAt;
    const upperTime = (order === "newest" ? after : through)?.createdAt;
    const lower =
      lowerTime !== undefined && (since === null || lowerTime > since) ? lowerTime : since;
    const upper =
      upperTime !== undefined && (until === null || upperTime < until)
        ? sql`AND messages.created_at <= ${upperTime}`
        : until === null
          ? sql``
          : sql`AND messages.created_at < ${until}`;
    return sql`1
      ${lower === null ? sql`` : sql`AND messages.created_at >= ${lower}`}
      ${upper}
      ${
        after === null
          ? sql``
          : sql`AND (messages.created_at, messages.message_id)
            ${sql.literal(order === "newest" ? "<" : ">")} (${after.createdAt}, ${after.messageId})`
      }
      ${
        through === null
          ? sql``
          : sql`AND (messages.created_at, messages.message_id)
            ${sql.literal(order === "newest" ? ">=" : "<=")} (${through.createdAt}, ${through.messageId})`
      }`;
  };

  // A covering index serves this prepass (thread-created, or the user-time index). Only the cutoff
  // and its lookahead cross the database boundary, and neither row requires reading payloads.
  // The user-time window counts entries before any scope check, so a small project or deleted
  // threads cannot stretch it into a walk over the whole index; such pages may come back empty.
  const timeWindowEnd = SqlSchema.findAll({
    Request: TimeWindowRequest,
    Result: TimeKey,
    execute: (request) => sql`
      SELECT messages.created_at AS "createdAt", messages.message_id AS "messageId"
      ${
        request.userTime
          ? sql`FROM ${userTimeMessages}
            WHERE messages.role = 'user' AND ${timeRange(request, null)}`
          : sql`${timeSource}
            WHERE ${timeRange(request, null)} AND ${scopedThreads(request)}`
      }
      ORDER BY ${timeOrder(request.order)}
      LIMIT 2 OFFSET ${SCAN_WINDOW_ROWS - 1}
    `,
  });

  const timeCandidates = SqlSchema.findAll({
    Request: TimeCandidatesRequest,
    Result: CandidateRow,
    execute: ({ since, until, order, after, threadId, through, userTime, ...filters }) => {
      const range = sql`${userTime ? sql`messages.role = 'user' AND ` : sql``}${timeRange(
        { since, until, order, after },
        through,
      )}`;
      return selectCandidates(
        filters,
        sql`${range} ${threadId === null ? sql`` : sql`AND threads.thread_id = ${threadId}`}`,
        timeOrder(order),
        false,
        // Keep the seek predicates visible to the planner and short-circuit payload checks even
        // if SQLite visits keys outside the tuple bounds at a shared timestamp. Naming the scope
        // too defers payload checks past the thread join, so out-of-scope rows skip the JSON.
        userTime
          ? sql`${range} AND ${scopedThreads(filters)}`
          : through === null
            ? undefined
            : range,
        userTime ? userTimeSource : timeSource,
      );
    },
  });

  const read = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    sql.withTransaction(effect).pipe(
      NodeSqliteClient.readOnly,
      Effect.mapError((cause) => new MessageSearchError({ reason: "query", cause })),
    );

  const startAfter = Effect.fn("MessageSearch.startAfter")(function* (
    position: CursorPosition | null,
  ) {
    if (position === null) return 0;
    if (position.id === null) return position.rowid;
    const [anchor] = yield* anchorRowid({ messageId: position.id });
    // A purged anchor's rowid can be reused by the next insert, so resume at it, not after. Rows
    // that fill purged rowids below it are missed; only purging the newest messages does that.
    if (anchor === undefined) return position.rowid - 1;
    return position.from === true ? anchor.rowid - 1 : anchor.rowid;
  });

  const candidateFilters = (input: MessageSearchInput): typeof CandidateFilters.Type => {
    const authors = input.authors ?? MessageAuthor.literals;
    return {
      threadIds: input.threadIds ?? null,
      projectId: input.projectId ?? null,
      roles: rolesFor(authors),
      authors,
      senderThreadId: input.senderThreadId ?? null,
      query: input.query ?? null,
      limit: input.limit + 1,
    };
  };

  const searchByTime = Effect.fn("MessageSearch.searchByTime")(function* (
    input: MessageSearchInput,
  ) {
    const cursor = input.cursor;
    const position =
      cursor === undefined
        ? { order: input.order ?? (input.query === undefined ? "oldest" : "newest"), after: null }
        : yield* Effect.fromOption(
            decodeTimeCursor(
              cursor.startsWith(TIME_CURSOR_PREFIX)
                ? Buffer.from(cursor.slice(TIME_CURSOR_PREFIX.length), "base64url").toString()
                : undefined,
            ),
          ).pipe(
            Effect.mapError((cause) => new MessageSearchError({ reason: "invalid_cursor", cause })),
          );
    const { order } = position;
    if (input.order !== undefined && input.order !== order) {
      return yield* new MessageSearchError({ reason: "invalid_cursor" });
    }
    const filters = candidateFilters(input);
    const request = {
      ...filters,
      ...position,
      threadId: input.threadId ?? null,
      since: input.since === undefined ? null : DateTime.formatIso(input.since),
      until: input.until === undefined ? null : DateTime.formatIso(input.until),
      userTime:
        input.threadId === undefined &&
        input.threadIds === undefined &&
        !filters.roles.includes("assistant"),
    };
    const { rows, through } = yield* read(
      Effect.gen(function* () {
        const [end, lookahead] = request.threadId === null ? yield* timeWindowEnd(request) : [];
        const through = lookahead === undefined ? null : (end ?? null);
        const rows = yield* timeCandidates({ ...request, through });
        return { rows, through };
      }),
    );
    const page = rows.slice(0, input.limit);
    const moreMatches = rows.length > page.length;
    const last = (moreMatches ? page.at(-1) : (through ?? page.at(-1))) ?? position.after;
    return {
      matches: page.map((row) => formatMatch(row, input.maxChars)),
      nextCursor: encodeTimeCursor({
        order,
        after: last === null ? null : { createdAt: last.createdAt, messageId: last.messageId },
      }),
      more: moreMatches || through !== null,
    };
  });

  const search: MessageSearch["Service"]["search"] = Effect.fn("MessageSearch.search")(
    function* (input) {
      if (
        input.order !== undefined ||
        input.since !== undefined ||
        input.until !== undefined ||
        (input.cursor === undefined
          ? input.query !== undefined
          : input.cursor.startsWith(TIME_CURSOR_PREFIX))
      ) {
        return yield* searchByTime(input);
      }
      const position =
        input.cursor === undefined
          ? null
          : yield* Effect.fromOption(decodeCursor(input.cursor)).pipe(
              Effect.mapError(
                (cause) => new MessageSearchError({ reason: "invalid_cursor", cause }),
              ),
            );
      return yield* read(
        Effect.gen(function* () {
          const after = yield* startAfter(position);
          const [last] = yield* lastRow(undefined);
          if (last === undefined || last.rowid <= after) {
            return {
              matches: [],
              nextCursor: input.cursor ?? encodeCursor({ v: 1, rowid: after, id: null }),
              more: false,
            };
          }
          // Rowids are dense enough that a fixed span bounds the rows read without walking them.
          const windowed = input.threadId === undefined && after + SCAN_WINDOW_ROWS < last.rowid;
          const [end] = windowed
            ? yield* lastAtOrBefore({ rowid: after + SCAN_WINDOW_ROWS })
            : [undefined];
          // A span with no rows left still moves the cursor past it.
          const through = !windowed
            ? last
            : end !== undefined && end.rowid > after
              ? end
              : { rowid: after + SCAN_WINDOW_ROWS, messageId: null };
          const rows = yield* candidates({
            ...candidateFilters(input),
            after,
            through: through.rowid,
            threadId: input.threadId ?? null,
          });
          const matches: Array<(typeof rows)[number]> = [];
          let next: { readonly cursor: CursorPosition; readonly more: boolean } | undefined;
          for (const row of rows) {
            if (row.unfinished !== 0) {
              next = {
                cursor: { v: 1, rowid: row.rowid, id: row.messageId, from: true },
                more: false,
              };
              break;
            }
            if (matches.length === input.limit) break;
            matches.push(row);
          }
          const lastMatch = matches.at(-1);
          next ??=
            rows.length > input.limit && lastMatch !== undefined
              ? { cursor: { v: 1, rowid: lastMatch.rowid, id: lastMatch.messageId }, more: true }
              : {
                  cursor: { v: 1, rowid: through.rowid, id: through.messageId },
                  more: through.rowid < last.rowid,
                };
          return {
            matches: matches.map((row) => formatMatch(row, input.maxChars)),
            nextCursor: encodeCursor(next.cursor),
            more: next.more,
          };
        }),
      );
    },
  );

  return MessageSearch.of({ search });
});

export const layer = Layer.effect(MessageSearch, make);
