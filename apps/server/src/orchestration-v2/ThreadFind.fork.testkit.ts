import type { ThreadFindForkSuiteFixtures } from "./ThreadFind.test.ts";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { assert, it } from "@effect/vitest";
import {
  EventId,
  RunId,
  NodeId,
  ProviderTurnId,
  ProviderThreadId,
  ProviderSessionId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import { encodeThreadHistoryCursor } from "./threadHistoryPaging.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
export function runThreadFindForkSuite({
  setup,
  commit,
  threadId,
  at,
  providerInstanceId,
  item,
  run,
  putItems,
  runId,
  thread,
  projectId,
  layerTest,
}: ThreadFindForkSuiteFixtures) {
  it.effect("sends running counts that keep the first match of a long thread selected", () =>
    Effect.gen(function* () {
      const projection = yield* setup;
      const texts = new Map([
        [3, "need**le**"],
        [40, "needle"],
        [900, "needle needle"],
        [905, "needle"],
        [1_100, "needle"],
      ]);
      yield* putItems(
        Array.from({ length: 1_200 }, (_, i) => item(`m:${i}`, i + 1, texts.get(i) ?? "other")),
      );
      const frames = (query: string, options: { entryId?: string; offset?: number } = {}) =>
        projection
          .searchThreadStream({
            threadId,
            query,
            ...(options.entryId ? { start: { entryId: options.entryId, occurrence: 0 } } : {}),
            ...(options.offset ? { offset: options.offset } : {}),
          })
          .pipe(
            Stream.runCollect,
            Effect.map((results) =>
              results.map(({ complete, totalMatches, activeIndex, match }) => [
                complete !== false,
                `${activeIndex + 1}/${totalMatches}`,
                match && `${match.entryId}#${match.occurrence}`,
              ]),
            ),
          );
      // The first match, then all messages that hold the query as written, then the joined word.
      assert.deepEqual(yield* frames("needle", { entryId: "m:890" }), [
        [false, "1/2", "m:900#0"],
        [false, "2/5", "m:900#0"],
        [true, "3/6", "m:900#0"],
      ]);
      assert.deepEqual(yield* frames("needle", { entryId: "m:900", offset: 1 }), [
        [true, "4/6", "m:900#1"],
      ]);
      assert.deepEqual(yield* frames("absent", { entryId: "m:890" }), [[true, "1/0", null]]);
      // A start whose match only shows once rendered is still the first match, and steps count it.
      yield* putItems([item("m:1200", 1_201, "other")], "more");
      assert.deepEqual(yield* frames("needle", { entryId: "m:3" }), [
        [false, "1/1", "m:3#0"],
        [false, "1/6", "m:3#0"],
        [true, "1/6", "m:3#0"],
      ]);
      assert.deepEqual(yield* frames("needle", { entryId: "m:3", offset: 1 }), [
        [true, "2/6", "m:40#0"],
      ]);
      yield* putItems([item("m:1200", 1_201, "other again")], "again");
      assert.deepEqual(yield* frames("needle", { entryId: "m:3", offset: -1 }), [
        [true, "6/6", "m:1100#0"],
      ]);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each([false, true])(
    "retains compaction fork evidence in bounded, paged, and inherited history (session: %s)",
    (withSession) =>
      Effect.gen(function* () {
        const projection = yield* setup;
        const providerTurnId = ProviderTurnId.make("turn:compact");
        const providerThreadId = ProviderThreadId.make("provider-thread:compact");
        const nodeId = NodeId.make("node:compact");
        const driver = ProviderDriverKind.make("codex");
        const nativeTurnRef = {
          driver,
          nativeId: "native:compact",
          strength: "strong",
        } as const;
        const capabilities = {
          ...CodexProviderCapabilities,
          context: { ...CodexProviderCapabilities.context, maxRecommendedHandoffChars: null },
        };
        if (withSession) {
          const providerSessionId = ProviderSessionId.make("session:compact");
          yield* commit([
            {
              id: EventId.make("session:compact:attached"),
              type: "provider-session.attached",
              threadId,
              driver,
              occurredAt: at(1),
              payload: {
                id: providerSessionId,
                driver,
                providerInstanceId,
                status: "ready",
                cwd: "/workspace",
                model: "gpt-6",
                capabilities,
                createdAt: at(1),
                updatedAt: at(1),
                lastError: null,
              },
            },
            {
              id: EventId.make("provider-thread:compact:updated"),
              type: "provider-thread.updated",
              threadId,
              driver,
              occurredAt: at(1),
              payload: {
                id: providerThreadId,
                driver,
                providerInstanceId,
                providerSessionId,
                appThreadId: threadId,
                ownerNodeId: null,
                nativeThreadRef: null,
                nativeConversationHeadRef: null,
                status: "active",
                firstRunOrdinal: null,
                lastRunOrdinal: null,
                handoffIds: [],
                forkedFrom: null,
                createdAt: at(1),
                updatedAt: at(1),
              },
            },
          ]);
        }
        yield* commit([
          {
            id: EventId.make("turn:compact:completed"),
            type: "provider-turn.updated",
            threadId,
            nodeId,
            driver,
            occurredAt: at(1),
            payload: {
              id: providerTurnId,
              providerThreadId,
              nodeId,
              runAttemptId: null,
              nativeTurnRef,
              ordinal: 1,
              status: "completed",
              startedAt: at(1),
              completedAt: at(2),
            },
          },
        ]);
        const compact: OrchestrationV2TurnItem = {
          ...item("compact", 1, ""),
          type: "compaction",
          driver,
          providerThreadId,
          providerTurnId,
        };
        const laterRunId = RunId.make("run:later");
        yield* commit([run(threadId, laterRunId, 2)]);
        yield* putItems([compact, { ...item("later", 2, "later"), runId: laterRunId }]);
        const recent = yield* projection.getThreadSnapshotWindow(threadId, { rowLimit: 1 });
        assert.equal(
          recent.projection.runs.some((run) => run.id === runId),
          false,
        );
        const page = yield* projection.getThreadHistoryPage(
          threadId,
          encodeThreadHistoryCursor({
            snapshotSequence: recent.snapshotSequence,
            sourceThreadId: threadId,
            sourceItemId: "later",
            position: 1,
          }),
        );
        const expected = {
          runStatus: "completed",
          nativeTurnRef,
          ...(withSession ? { capabilities } : {}),
        } as const;
        assert.deepEqual(
          page.items.find((row) => row.sourceItemId === compact.id)?.compactionForkSupport,
          expected,
        );
        const oldWindow = yield* projection.getThreadSnapshotWindow(threadId, {
          rowLimit: 1,
          anchorItemId: compact.id,
        });
        assert.deepEqual(oldWindow.projection.visibleTurnItems[0]?.compactionForkSupport, expected);
        const childId = ThreadId.make("thread:compact-child");
        const child = thread(childId, projectId);
        if (child.type !== "thread.created") return;
        yield* commit([
          { ...child, payload: { ...child.payload, forkedFrom: { type: "run", threadId, runId } } },
        ]);
        const inherited = yield* projection.getThreadSnapshotWindow(childId, { rowLimit: 2 });
        assert.deepEqual(
          inherited.projection.visibleTurnItems.find((row) => row.sourceItemId === compact.id)
            ?.compactionForkSupport,
          expected,
        );
      }).pipe(Effect.provide(layerTest)),
  );
}
