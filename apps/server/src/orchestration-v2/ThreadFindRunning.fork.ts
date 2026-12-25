import type { OrchestrationV2SearchThreadInput } from "@t3tools/contracts/orchestrationV2";
import { countThreadSearchOccurrences } from "@t3tools/shared/threadSearch";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";
import { makeThreadFindSourceTest } from "./ThreadFindSkip.fork.ts";

/** A thread with more searchable messages shows its first match before all of them are loaded. */
const NEAR_THRESHOLD = 1_024;
const NEAR_MESSAGES = 128;
/** Source characters tested before other work gets a turn. */
const PLAN_BATCH_LENGTH = 65_536;
const FRAME_INTERVAL_MS = 250;
/** Messages from the start on that are parsed first, as a match there may only show once rendered. */
const START_MESSAGES = 8;

export interface ThreadFindPin {
  readonly entryId: string;
  readonly occurrence: number;
}

/** The messages find reads first in a long thread: from the reading position on, as find goes. */
export const nearestThreadFindRows = Effect.fnUntraced(function* <
  Row extends { readonly sourceItemId: string },
>(
  sql: SqlClient.SqlClient,
  threadId: string,
  rows: readonly Row[],
  startEntryId: string | undefined,
) {
  if (rows.length <= NEAR_THRESHOLD) return null;
  // A message's entry is its message ID, a plan's its item ID. An inherited message is not found
  // here, and then find reads the whole thread at once.
  const [message] =
    startEntryId === undefined
      ? []
      : yield* sql<{ id: string }>`
          SELECT turn_item_id AS id FROM orchestration_v2_projection_turn_items
          WHERE thread_id = ${threadId} AND type IN ('user_message', 'assistant_message')
            AND json_valid(payload_json)
            AND json_extract(payload_json, '$.messageId') = ${startEntryId}`;
  const startItemId = message?.id ?? startEntryId;
  const start = rows.findIndex((row) => row.sourceItemId === startItemId);
  if (start < 0 && startEntryId !== undefined) return null;
  return Array.from(
    { length: NEAR_MESSAGES },
    (_, step) => rows[(Math.max(0, start) + step) % rows.length]!,
  );
});

/** Keeps the match an earlier frame of this search selected, wherever it now ranks. */
export function selectPinned<Doc extends { readonly entryId: string; readonly count: number }>(
  documents: readonly Doc[],
  pinned: ThreadFindPin,
) {
  let before = 0;
  let totalMatches = 0;
  let document: Doc | null = null;
  for (const doc of documents) {
    if (!document && doc.entryId === pinned.entryId && pinned.occurrence < doc.count) {
      document = doc;
      before = totalMatches;
    }
    totalMatches += doc.count;
  }
  const { occurrence } = pinned;
  return document && { totalMatches, activeIndex: before + occurrence, document, occurrence };
}

interface SourceRow {
  readonly position: number;
  readonly type: string;
  readonly payload: string;
}

/** Reads only the text, as decoding every message costs more than most searches need. */
const sourceText = (payload: string) => (JSON.parse(payload) as { readonly text: string }).text;

/**
 * Sorts messages by what their source says about the query: `likely` holds it as written, and
 * `skipped` cannot match, so it needs no parse. The others may still match once rendered; those
 * at the start count as likely, so find selects the first match a reader sees.
 */
export const planThreadFind = Effect.fnUntraced(function* <
  Row extends { readonly position: number },
>(
  rows: readonly (Row | (Row & SourceRow))[],
  input: Pick<OrchestrationV2SearchThreadInput, "query" | "skills">,
  folders: readonly (string | undefined)[],
  start: number,
) {
  const canMatch = makeThreadFindSourceTest(input.query, input.skills ?? [], folders);
  const likely = new Set<number>();
  const skipped = new Set<number>();
  let tested = 0;
  for (const [index, row] of rows.entries()) {
    if (!("payload" in row) || (row.type !== "user_message" && row.type !== "assistant_message")) {
      // Rendered messages are quick to count, and plans and question cards are few.
      likely.add(row.position);
      continue;
    }
    const text = sourceText(row.payload);
    if (countThreadSearchOccurrences(text, input.query) > 0) likely.add(row.position);
    else if (canMatch !== null && !canMatch(text)) skipped.add(row.position);
    else if (index >= start && index < start + START_MESSAGES) likely.add(row.position);
    tested += row.payload.length;
    if (tested >= PLAN_BATCH_LENGTH) {
      tested = 0;
      yield* Effect.yieldNow;
    }
  }
  return { likely, skipped };
});

/**
 * Counts the likely messages outward from `from`, so the matches around the selection are known
 * first, and calls `emit` a few times a second while the count grows.
 */
export const countLikelyRows = Effect.fnUntraced(function* <Row, E>(
  rows: readonly Row[],
  from: number,
  isLikely: (row: Row) => boolean,
  count: (row: Row) => Effect.Effect<{ readonly count: number }, E>,
  emit: Effect.Effect<void>,
) {
  const distance = (index: number) => {
    const steps = Math.abs(index - from);
    return Math.min(steps, rows.length - steps);
  };
  const order = rows
    .flatMap((row, index) => (isLikely(row) ? [{ row, away: distance(index) }] : []))
    .sort((a, b) => a.away - b.away);
  let sentAt = yield* Clock.currentTimeMillis;
  let grown = false;
  for (const { row } of order) {
    if ((yield* count(row)).count > 0) grown = true;
    const now = yield* Clock.currentTimeMillis;
    if (!grown || now - sentAt < FRAME_INTERVAL_MS) continue;
    sentAt = now;
    grown = false;
    yield* emit;
  }
});
