import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { serializeAssistantCitation } from "@t3tools/shared/assistantCitations";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as MessageSearch from "./MessageSearch.fork.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";

const layerTest = Layer.mergeAll(
  MessageSearch.layer,
  ProjectionStore.layer,
  ProjectStore.layer,
).pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provideMerge(SqlitePersistence.layerMemory));

const providerInstanceId = ProviderInstanceId.make("codex");
const at = (minute: number) => DateTime.makeUnsafe(Date.UTC(2026, 10, 24, 0, minute));
const project = ProjectId.make("project:messages");
const coordinator = ThreadId.make("thread:coordinator");
const worker = ThreadId.make("thread:worker");
const deleted = ThreadId.make("thread:deleted");

const createProject = (projectId = project) =>
  Effect.flatMap(ProjectStore.ProjectStoreV2, (projects) =>
    projects.apply({
      sequence: 0,
      eventId: EventId.make(`created:${projectId}`),
      aggregateKind: "project",
      aggregateId: projectId,
      occurredAt: DateTime.formatIso(at(0)),
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      type: "project.created",
      payload: {
        projectId,
        title: "Messages",
        workspaceRoot: "/work/messages",
        defaultModelSelection: null,
        scripts: [],
        createdAt: DateTime.formatIso(at(0)),
        updatedAt: DateTime.formatIso(at(0)),
      },
    }),
  );

const thread = (threadId: ThreadId, deletedAt: DateTime.Utc | null = null, projectId = project) =>
  ({
    id: EventId.make(`created:${threadId}`),
    type: "thread.created",
    threadId,
    providerInstanceId,
    occurredAt: at(0),
    payload: {
      createdBy: "user",
      creationSource: "web",
      id: threadId,
      projectId,
      title: `Title of ${threadId}`,
      providerInstanceId,
      modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      linkedPullRequest: null,
      branchPullRequest: null,
      activeProviderThreadId: null,
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
      forkedFrom: null,
      createdAt: at(0),
      updatedAt: at(0),
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt,
    },
  }) satisfies OrchestrationV2DomainEvent;

const message = (
  threadId: ThreadId,
  id: string,
  text: string,
  sender: {
    readonly role?: "user" | "assistant";
    readonly createdBy?: "user" | "agent";
    readonly senderThreadId?: ThreadId;
    readonly scheduledTaskId?: ScheduledTaskId;
    readonly streaming?: boolean;
    readonly runId?: RunId;
    readonly minute?: number;
  } = {},
) =>
  ({
    id: EventId.make(`message:${id}`),
    type: "message.updated",
    threadId,
    providerInstanceId,
    occurredAt: at(sender.minute ?? 1),
    payload: {
      createdBy: sender.createdBy ?? (sender.role === "assistant" ? "agent" : "user"),
      creationSource: sender.createdBy === "agent" ? "mcp" : "web",
      ...(sender.senderThreadId === undefined ? {} : { senderThreadId: sender.senderThreadId }),
      ...(sender.scheduledTaskId === undefined ? {} : { scheduledTaskId: sender.scheduledTaskId }),
      id: MessageId.make(id),
      threadId,
      runId: sender.runId ?? null,
      nodeId: null,
      role: sender.role ?? "user",
      text,
      attachments: [],
      streaming: sender.streaming ?? false,
      createdAt: at(sender.minute ?? 1),
      updatedAt: at(sender.minute ?? 1),
    },
  }) satisfies OrchestrationV2DomainEvent;

const ids = (result: MessageSearch.MessageSearchResult) =>
  result.matches.map((match) => match.messageId);

it.effect(
  "matches all terms across archived and subagent threads and resumes in cursor order",
  () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const messages = yield* MessageSearch.MessageSearch;
      yield* createProject();
      const archived = thread(coordinator);
      const child = thread(worker);
      yield* Effect.forEach(
        [
          { ...archived, payload: { ...archived.payload, archivedAt: at(4) } },
          {
            ...child,
            payload: {
              ...child.payload,
              lineage: {
                parentThreadId: coordinator,
                relationshipToParent: "subagent" as const,
                rootThreadId: coordinator,
              },
            },
          },
          message(worker, "latest", "Blue sky over water", { minute: 3, createdBy: "agent" }),
          message(coordinator, "first", "Water under a blue sky", { minute: 1 }),
          message(worker, "middle", "Blue water and sky", { minute: 2, role: "assistant" }),
          message(worker, "partial", "Blue sky", { minute: 4 }),
        ],
        projections.apply,
        { discard: true },
      );
      const input = { query: "water BLUE sky", limit: 1, maxChars: 100 };
      for (const order of [undefined, "oldest"] as const) {
        const first = yield* messages.search({ ...input, ...(order ? { order } : {}) });
        const second = yield* messages.search({ ...input, cursor: first.nextCursor });
        const last = yield* messages.search({ ...input, cursor: second.nextCursor });
        assert.deepEqual(
          [...ids(first), ...ids(second), ...ids(last)],
          order ? ["first", "middle", "latest"] : ["latest", "middle", "first"],
        );
        assert.isFalse(last.more);
      }
      const phrase = yield* messages.search({ ...input, query: 'water "blue sky"', limit: 10 });
      assert.deepEqual(ids(phrase), ["latest", "first"]);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("filters by author and resumes from a saved cursor with only newer messages", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const messages = yield* MessageSearch.MessageSearch;
    const sql = yield* SqlClient.SqlClient;
    const apply = (events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
      Effect.forEach(events, projections.apply, { discard: true });
    yield* createProject();
    yield* apply([
      thread(coordinator),
      thread(worker),
      thread(deleted, at(0)),
      // Imported history arrives with older times; it is still read after what came before.
      message(worker, "typed-1", "Farm the weekly boss first", { minute: 30 }),
      message(coordinator, "reply-1", "Noted", { role: "assistant" }),
      message(worker, "brief-1", "Do the dailies", {
        createdBy: "agent",
        senderThreadId: coordinator,
      }),
      message(worker, "scheduled-1", "Hourly check", {
        scheduledTaskId: ScheduledTaskId.make("task:hourly"),
      }),
      message(deleted, "typed-deleted", "Gone"),
      message(coordinator, "typed-2", "Never spend gems", { minute: 2 }),
    ]);

    const typed = yield* messages.search({ authors: ["user"], limit: 1, maxChars: 4 });
    assert.deepEqual(ids(typed), [MessageId.make("typed-1")]);
    assert.deepInclude(typed.matches[0], {
      author: "user",
      threadTitle: `Title of ${worker}`,
      text: "Farm",
      truncated: true,
    });
    assert.isTrue(typed.more);
    const rest = yield* messages.search({
      authors: ["user"],
      cursor: typed.nextCursor,
      limit: 10,
      maxChars: 100,
    });
    assert.deepEqual(ids(rest), [MessageId.make("typed-2")]);
    assert.isFalse(rest.more);

    // VACUUM may renumber rowids; the cursor still resumes after the same message.
    yield* sql`UPDATE orchestration_v2_projection_messages SET rowid = rowid + 50000`;
    // From the start, spans that now hold no rows still move the cursor on.
    let fromStart = yield* messages.search({ authors: ["user"], limit: 1, maxChars: 100 });
    const emptySpans = [];
    while (fromStart.matches.length === 0 && fromStart.more) {
      emptySpans.push(fromStart.nextCursor);
      fromStart = yield* messages.search({
        authors: ["user"],
        cursor: fromStart.nextCursor,
        limit: 1,
        maxChars: 100,
      });
    }
    assert.strictEqual(emptySpans.length, 2);
    assert.deepEqual(ids(fromStart), [MessageId.make("typed-1")]);
    yield* apply([message(coordinator, "typed-3", "Also skip the shop")]);
    const later = yield* messages.search({
      authors: ["user"],
      cursor: rest.nextCursor,
      limit: 10,
      maxChars: 100,
    });
    assert.deepEqual(ids(later), [MessageId.make("typed-3")]);
    const caughtUp = yield* messages.search({
      authors: ["user"],
      cursor: later.nextCursor,
      limit: 10,
      maxChars: 100,
    });
    assert.deepEqual(ids(caughtUp), []);
    assert.isFalse(caughtUp.more);

    const pastGap = emptySpans.at(-1);
    const fromCoordinator = yield* messages.search({
      cursor: pastGap,
      authors: ["agent"],
      senderThreadId: coordinator,
      limit: 10,
      maxChars: 100,
    });
    assert.deepEqual(ids(fromCoordinator), [MessageId.make("brief-1")]);
    assert.deepEqual(
      ids(
        yield* messages.search({
          threadId: worker,
          authors: ["scheduled_task"],
          limit: 10,
          maxChars: 100,
        }),
      ),
      [MessageId.make("scheduled-1")],
    );
    assert.deepEqual(
      ids(yield* messages.search({ cursor: pastGap, query: "SPEND", limit: 10, maxChars: 100 })),
      [MessageId.make("typed-2")],
    );
    const poll = yield* messages.search({
      cursor: pastGap,
      query: "gems spend",
      limit: 10,
      maxChars: 100,
    });
    assert.deepEqual(ids(poll), [MessageId.make("typed-2")]);
    yield* apply([message(worker, "later", "Spend more gems", { minute: 1 })]);
    assert.deepEqual(
      ids(
        yield* messages.search({
          cursor: poll.nextCursor,
          query: "gems spend",
          limit: 10,
          maxChars: 100,
        }),
      ),
      [MessageId.make("later")],
    );
    const invalid = yield* Effect.flip(
      messages.search({ cursor: "not-a-cursor", limit: 10, maxChars: 100 }),
    );
    assert.strictEqual(invalid.reason, "invalid_cursor");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("stops before a reply still streaming in a live run, then returns it finished", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const messages = yield* MessageSearch.MessageSearch;
    const sql = yield* SqlClient.SqlClient;
    const threadId = ThreadId.make("thread:streaming");
    const runId = RunId.make("run:streaming");
    const apply = (events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
      Effect.forEach(events, projections.apply, { discard: true });
    yield* createProject();
    yield* apply([thread(threadId)]);
    yield* sql`
      INSERT INTO orchestration_v2_projection_runs
        (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
      VALUES (${runId}, ${threadId}, 1, 'codex', 'running', ${DateTime.formatIso(at(0))}, '{}')
    `;
    yield* apply([
      message(threadId, "streaming-reply", "Partial", {
        role: "assistant",
        streaming: true,
        runId,
      }),
      message(threadId, "after-reply", "Queued follow-up"),
    ]);

    const first = yield* messages.search({ threadId, limit: 10, maxChars: 100 });
    assert.deepEqual(ids(first), []);
    assert.isFalse(first.more);

    yield* apply([
      message(threadId, "streaming-reply", "Partial, now complete", { role: "assistant", runId }),
    ]);
    yield* sql`UPDATE orchestration_v2_projection_runs SET status = 'completed'`;
    const resumed = yield* messages.search({
      threadId,
      cursor: first.nextCursor,
      limit: 10,
      maxChars: 100,
    });
    assert.deepEqual(ids(resumed), [
      MessageId.make("streaming-reply"),
      MessageId.make("after-reply"),
    ]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("seeks to a project time range and pages messages across selected threads", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const messages = yield* MessageSearch.MessageSearch;
    const sql = yield* SqlClient.SqlClient;
    const outsideProject = ProjectId.make("project:outside");
    const outsideThread = ThreadId.make("thread:outside");
    const unselected = ThreadId.make("thread:unselected");
    const comment = "Hold the release until Tuesday. 🕒";
    const quote = "Ship on Monday?";
    const citation = serializeAssistantCitation({
      version: 1,
      environmentId: EnvironmentId.make("env:messages"),
      threadId: coordinator,
      messageId: MessageId.make("quoted-answer"),
      text: quote,
      start: 0,
      end: quote.length,
      prefix: "",
      suffix: "",
      comment,
    });
    const longQuote = "Prior explanation. ".repeat(112);
    const quoted = {
      version: 1 as const,
      environmentId: EnvironmentId.make("env:messages"),
      threadId: coordinator,
      messageId: MessageId.make("long-answer"),
      text: longQuote,
      start: 0,
      end: longQuote.length,
      prefix: "",
      suffix: "",
    };
    const decision = "Keep the exact switch setting.";
    yield* createProject();
    yield* createProject(outsideProject);
    yield* Effect.forEach(
      [
        thread(coordinator),
        thread(worker),
        thread(unselected),
        thread(deleted, at(0)),
        thread(outsideThread, null, outsideProject),
        message(worker, "z-tie", "Proceed with the release", { minute: 3 }),
        message(coordinator, "at-end", "Release confirmed", { minute: 4 }),
        message(coordinator, "at-start", "Release requested", { minute: 2 }),
        message(coordinator, "a-tie", `My decision: ${citation}`, { minute: 3 }),
        message(worker, "too-early", "Release postponed", { minute: 1 }),
        message(unselected, "unselected", "Release postponed", { minute: 3 }),
        message(deleted, "deleted", "Release postponed", { minute: 3 }),
        message(outsideThread, "outside", "Release postponed", { minute: 3 }),
        message(worker, "agent", "Release postponed", { minute: 3, createdBy: "agent" }),
        message(worker, "no-match", "Check the docs", { minute: 3 }),
        message(
          coordinator,
          "long-quote",
          `${serializeAssistantCitation(quoted)} ${serializeAssistantCitation({ ...quoted, comment: decision })}`,
          { minute: 3 },
        ),
      ],
      projections.apply,
      { discard: true },
    );

    const input = {
      projectId: project,
      authors: ["user"] as const,
      query: "release",
      order: "oldest" as const,
      since: at(2),
      until: at(4),
      limit: 10,
      maxChars: 150,
    };
    const statements: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
    const observe: Statement.Transformer = (statement) => {
      const compiled = statement.compile();
      if (compiled[0].includes("AS text") && compiled[0].includes("ORDER BY messages.created_at")) {
        statements.push(compiled);
      }
      return Effect.succeed(statement);
    };
    const projectWide = yield* messages
      .search(input)
      .pipe(Effect.provideService(Statement.CurrentTransformer, observe));
    assert.deepEqual(ids(projectWide), [
      MessageId.make("at-start"),
      MessageId.make("a-tie"),
      MessageId.make("unselected"),
      MessageId.make("z-tie"),
    ]);
    const explain = ([query, params]: (typeof statements)[number]) =>
      sql
        .unsafe<{ detail: string }>(`EXPLAIN QUERY PLAN ${query}`, params)
        .pipe(Effect.map((plan) => plan.map(({ detail }) => detail).join("\n")));
    assert.lengthOf(statements, 1);
    const projectPlan = yield* explain(statements[0]!);
    const dateSeek =
      /SEARCH messages USING INDEX orchestration_v2_projection_messages_thread_created_idx \(thread_id=\? AND created_at>\? AND created_at<\?\)/;
    const userTimeSeek =
      /SEARCH messages USING INDEX fork_messages_user_created_idx \(created_at>\?/;
    assert.match(projectPlan, userTimeSeek);
    assert.notInclude(projectPlan, "TEMP B-TREE");

    const newest = {
      ...input,
      threadIds: [coordinator, worker],
      order: "newest" as const,
      limit: 1,
    };
    statements.length = 0;
    const first = yield* messages
      .search(newest)
      .pipe(Effect.provideService(Statement.CurrentTransformer, observe));
    assert.lengthOf(statements, 1);
    assert.match(yield* explain(statements[0]!), dateSeek);
    assert.deepEqual(ids(first), [MessageId.make("z-tie")]);
    assert.isTrue(first.more);
    const second = yield* messages
      .search({ ...newest, cursor: first.nextCursor })
      .pipe(Effect.provideService(Statement.CurrentTransformer, observe));
    assert.deepEqual(ids(second), [MessageId.make("a-tie")]);
    assert.isTrue(second.more);
    assert.deepInclude(second.matches[0], {
      text: `My decision: ${quote}\nComment: ${comment}`,
      citations: [{ quote, comment }],
    });
    const indexedBound = (statement: (typeof statements)[number], operator: "<=" | ">=") => {
      const [query, params] = statement;
      const scalar = `messages.created_at ${operator} ?`;
      const start = query.indexOf(scalar);
      assert.isAtLeast(start, 0, query);
      return params[query.slice(0, start).split("?").length - 1];
    };
    assert.equal(indexedBound(statements[1]!, "<="), DateTime.formatIso(at(3)));
    assert.match(yield* explain(statements[1]!), dateSeek);
    const oldest = yield* messages.search({ ...input, limit: 2 });
    yield* messages
      .search({ ...input, limit: 2, cursor: oldest.nextCursor })
      .pipe(Effect.provideService(Statement.CurrentTransformer, observe));
    assert.equal(indexedBound(statements[2]!, ">="), DateTime.formatIso(at(3)));
    assert.match(yield* explain(statements[2]!), userTimeSeek);
    const quotedDecision = yield* messages.search({
      ...input,
      query: "exact switch",
      maxChars: 2000,
    });
    assert.deepEqual(ids(quotedDecision), [MessageId.make("long-quote")]);
    assert.deepInclude(quotedDecision.matches[0], {
      citations: [
        { quote: longQuote.slice(0, 985), quoteTruncated: true },
        { quote: longQuote.slice(0, 985), quoteTruncated: true, comment: decision },
      ],
      truncated: true,
    });
    const last = yield* messages.search({ ...newest, cursor: second.nextCursor });
    assert.deepEqual(ids(last), [MessageId.make("at-start")]);
    assert.isFalse(last.more);
    const reversed = yield* Effect.flip(
      messages.search({ ...newest, order: "oldest", cursor: first.nextCursor }),
    );
    assert.strictEqual(reversed.reason, "invalid_cursor");
    const noThreads = yield* messages.search({ ...input, threadIds: [] });
    assert.deepEqual(ids(noThreads), []);
    for (const [since, until] of [
      [at(-2), at(0)],
      [at(5), at(6)],
    ] as const) {
      const empty = yield* messages.search({ ...newest, since, until });
      assert.deepEqual(ids(empty), []);
      assert.isFalse(empty.more);
      const emptyThread = yield* messages.search({ ...input, threadId: coordinator, since, until });
      assert.deepEqual(ids(emptyThread), []);
      assert.isFalse(emptyThread.more);
    }
  }).pipe(Effect.provide(layerTest)),
);

// regression: https://github.com/Alb11747/t3code/issues/339, the first quotes used up the space.
it.effect("shares the space after comments among all quotes and marks each cut one", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const messages = yield* MessageSearch.MessageSearch;
    const cite = (text: string, comment?: string) =>
      serializeAssistantCitation({
        version: 1,
        environmentId: EnvironmentId.make("env:messages"),
        threadId: coordinator,
        messageId: MessageId.make("quoted-answer"),
        text,
        start: 0,
        end: text.length,
        prefix: "",
        suffix: "",
        ...(comment === undefined ? {} : { comment }),
      });
    const long = (index: number) => `${index} `.padEnd(250, "synthetic ");
    const token = "A".repeat(43);
    const hook = `/api/hooks/task/${token}`;
    yield* createProject();
    yield* Effect.forEach(
      [
        thread(coordinator),
        message(
          coordinator,
          "many",
          Array.from({ length: 10 }, (_, index) => cite(long(index), "What is this?")).join(" "),
        ),
        message(
          coordinator,
          "mixed",
          [cite("🕒".repeat(50)), cite("short", "Why?"), cite(long(1)), cite(hook)].join(" "),
        ),
      ],
      projections.apply,
      { discard: true },
    );
    const search = (id: string, maxChars: number) =>
      messages
        .search({ threadId: coordinator, limit: 10, maxChars })
        .pipe(
          Effect.map(
            ({ matches }) =>
              matches.find(({ messageId }) => messageId === MessageId.make(id))!.citations!,
          ),
        );
    const used = (citations: Effect.Success<ReturnType<typeof search>>) =>
      citations.reduce((sum, { quote, comment = "" }) => sum + quote.length + comment.length, 0);

    const many = yield* search("many", 900);
    assert.deepEqual(
      many,
      Array.from({ length: 10 }, (_, index) => ({
        quote: long(index).slice(0, 77),
        quoteTruncated: true as const,
        comment: "What is this?",
      })),
    );
    assert.equal(used(many), 900);

    // 130 comment characters leave no room for any quote.
    const noRoom = yield* search("many", 130);
    assert.deepEqual(
      noRoom,
      Array.from({ length: 10 }, () => ({
        quote: "",
        quoteTruncated: true as const,
        comment: "What is this?",
      })),
    );

    const mixed = yield* search("mixed", 100);
    assert.isAtMost(used(mixed), 100);
    assert.deepEqual(mixed[1], { quote: "short", comment: "Why?" });
    assert.match(mixed[0]!.quote, /^(?:🕒)+$/u);
    assert.isTrue(mixed[0]!.quoteTruncated);
    assert.isTrue(mixed[2]!.quoteTruncated);
    for (const maxChars of [100, 2000]) {
      assert.notInclude(JSON.stringify(yield* search("mixed", maxChars)), "AAAA");
    }
    for (const citation of yield* search("mixed", 2000)) {
      assert.notProperty(citation, "quoteTruncated");
    }
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each([
  { authors: undefined, index: "orchestration_v2_projection_messages_thread_created_idx" },
  { authors: ["user"] as const, index: "fork_messages_user_created_idx" },
])(
  "continues a newest-first keyword search after an empty scan window ($index)",
  ({ authors, index }) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const messages = yield* MessageSearch.MessageSearch;
      const third = ThreadId.make("thread:third");
      yield* createProject();
      yield* Effect.forEach(
        [thread(coordinator), thread(worker), thread(third)],
        projections.apply,
        {
          discard: true,
        },
      );

      const timestamp = DateTime.formatIso(at(1));
      const keyword = "launch decision";
      // Every row ties on the timestamp, so advancing by date alone would skip the match.
      yield* sql`
      WITH RECURSIVE fixture(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM fixture WHERE n < 30000)
      INSERT INTO orchestration_v2_projection_messages
        (message_id, thread_id, role, streaming, created_at, updated_at, payload_json)
      SELECT printf('message:%05d', n),
        CASE n % 3 WHEN 0 THEN ${coordinator} WHEN 1 THEN ${worker} ELSE ${third} END,
        'user', 0, ${timestamp}, ${timestamp},
        json_object('text', CASE n WHEN 1 THEN ${keyword} ELSE 'ordinary message' END)
      FROM fixture
    `;

      const statements: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
      const observe: Statement.Transformer = (statement) => {
        const compiled = statement.compile();
        if (compiled[0].includes("ORDER BY messages.created_at")) statements.push(compiled);
        return Effect.succeed(statement);
      };
      const input = {
        projectId: project,
        ...(authors === undefined ? {} : { authors }),
        query: `"${keyword}"`,
        limit: 1,
        maxChars: 100,
      };
      const first = yield* messages
        .search(input)
        .pipe(Effect.provideService(Statement.CurrentTransformer, observe));
      assert.deepEqual(ids(first), []);
      assert.isTrue(first.more);
      assert.lengthOf(statements, 2);
      const [keyQuery, keyParams] = statements[0]!;
      const plan = yield* sql.unsafe<{ detail: string }>(
        `EXPLAIN QUERY PLAN ${keyQuery}`,
        keyParams,
      );
      assert.include(plan.map(({ detail }) => detail).join("\n"), `COVERING INDEX ${index}`);

      // Make the keyword accept every candidate and lift the output limit to count the payload
      // window itself. A LIMIT on matched rows alone would let all 30,000 through.
      const [payloadQuery, payloadParams] = statements[1]!;
      const count = yield* sql.unsafe<{ checked: number }>(
        `SELECT count(*) AS checked FROM (${payloadQuery})`,
        [...payloadParams.slice(0, -1).map((value) => (value === keyword ? "" : value)), 30000],
      );
      assert.equal(count[0]?.checked, 20000);
      const next = yield* messages.search({ ...input, cursor: first.nextCursor });
      assert.deepEqual(ids(next), [MessageId.make("message:00001")]);
      assert.isFalse(next.more);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("finds a user message in any thread from its timestamp through the time index", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const messages = yield* MessageSearch.MessageSearch;
    const sql = yield* SqlClient.SqlClient;
    const outsideProject = ProjectId.make("project:outside");
    const outsideThread = ThreadId.make("thread:outside");
    yield* createProject();
    yield* createProject(outsideProject);
    yield* Effect.forEach(
      [
        thread(coordinator),
        thread(deleted, at(0)),
        thread(outsideThread, null, outsideProject),
        message(coordinator, "earlier", "Earlier instruction", { minute: 2 }),
        message(outsideThread, "instruction", "Use the staging database", { minute: 3 }),
        message(outsideThread, "reply", "Done", { minute: 3, role: "assistant" }),
        message(coordinator, "relayed", "Relayed by an agent", { minute: 3, createdBy: "agent" }),
        message(deleted, "deleted", "Deleted thread", { minute: 3 }),
      ],
      projections.apply,
      { discard: true },
    );

    const statements: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
    const observe: Statement.Transformer = (statement) => {
      const compiled = statement.compile();
      if (compiled[0].includes("ORDER BY messages.created_at")) statements.push(compiled);
      return Effect.succeed(statement);
    };
    const window = { since: at(3), until: at(4), limit: 10, maxChars: 100 };
    const found = yield* messages
      .search({ ...window, authors: ["user"] })
      .pipe(Effect.provideService(Statement.CurrentTransformer, observe));
    assert.deepEqual(ids(found), [MessageId.make("instruction")]);
    assert.isFalse(found.more);
    assert.lengthOf(statements, 2);
    for (const [query, params] of statements) {
      const plan = (yield* sql.unsafe<{ detail: string }>(`EXPLAIN QUERY PLAN ${query}`, params))
        .map(({ detail }) => detail)
        .join("\n");
      assert.match(
        plan,
        /USING (COVERING )?INDEX fork_messages_user_created_idx \(created_at>\? AND created_at<\?\)/,
      );
      assert.notInclude(plan, "SCAN threads");
      assert.notInclude(plan, "TEMP B-TREE");
    }
    const relayed = yield* messages.search({ ...window, authors: ["agent"], order: "newest" });
    assert.deepEqual(ids(relayed), [MessageId.make("relayed")]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("pages past a time window filled with user messages outside the project", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const messages = yield* MessageSearch.MessageSearch;
    const sql = yield* SqlClient.SqlClient;
    const outsideProject = ProjectId.make("project:outside");
    const outsideThread = ThreadId.make("thread:outside");
    yield* createProject();
    yield* createProject(outsideProject);
    yield* Effect.forEach(
      [
        thread(coordinator),
        thread(outsideThread, null, outsideProject),
        message(coordinator, "target", "Keep the old schema", { minute: 2 }),
      ],
      projections.apply,
      { discard: true },
    );
    const timestamp = DateTime.formatIso(at(1));
    // One more than a scan window, so the first window holds no message from the project.
    yield* sql`
      WITH RECURSIVE fixture(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM fixture WHERE n < 20001)
      INSERT INTO orchestration_v2_projection_messages
        (message_id, thread_id, role, streaming, created_at, updated_at, payload_json)
      SELECT printf('outside:%05d', n), ${outsideThread}, 'user', 0, ${timestamp}, ${timestamp},
        json_object('text', 'outside message')
      FROM fixture
    `;
    const input = {
      projectId: project,
      authors: ["user"] as const,
      since: at(0),
      limit: 5,
      maxChars: 100,
    };
    const first = yield* messages.search(input);
    assert.deepEqual(ids(first), []);
    assert.isTrue(first.more);
    const next = yield* messages.search({ ...input, cursor: first.nextCursor });
    assert.deepEqual(ids(next), [MessageId.make("target")]);
    assert.isFalse(next.more);
  }).pipe(Effect.provide(layerTest)),
);
