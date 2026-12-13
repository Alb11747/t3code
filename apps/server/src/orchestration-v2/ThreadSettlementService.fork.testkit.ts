import type {
  WhenDonePolicyFixtures,
  WhenDoneWorkerFixtures,
} from "./ThreadSettlementService.test.ts";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import { DEFAULT_SERVER_SETTINGS, ProjectId, RunId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";
import { TestClock } from "effect/testing";
import * as ThreadSettlementService from "./ThreadSettlementService.ts";
export function runWhenDonePolicy({ shell, at, DAY_MS, NOW_MS }: WhenDonePolicyFixtures) {
  it("settles a When done thread as soon as its latest run completes", () => {
    const input = {
      thread: shell({
        status: "completed",
        latestUserMessageAt: at(-2 * 60 * 1_000),
        latestRunId: RunId.make("run-1"),
        latestRunStartedAt: at(-2 * 60 * 1_000),
        latestRunCompletedAt: at(-1_000),
        autoSettleAlwaysAt: at(-DAY_MS),
        linkedPullRequest: {
          projectId: ProjectId.make("project-1"),
          repository: "owner/repo",
          number: 1,
          url: "https://example.test/owner/repo/pull/1",
        },
      }),
      pullRequest: null,
      nowMs: NOW_MS,
      autoSettleAfterDays: null,
      autoSettleOnMerge: false,
      autoSettleKeepPullRequests: true,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toEqual(at(-1_000));
    for (const thread of [
      { ...input.thread, autoSettleAlwaysAt: null },
      { ...input.thread, status: "failed" as const },
      { ...input.thread, status: "interrupted" as const },
      { ...input.thread, status: "idle" as const, latestRunId: null },
      { ...input.thread, pinnedAt: at(-DAY_MS) },
    ]) {
      expect(ThreadSettlementService.resolveAutoSettlementAt({ ...input, thread })).toBeNull();
    }
  });
}

export function runWhenDoneWorker({
  NOW,
  makeThread,
  makeHarness,
  makeSnapshot,
  startHarness,
}: WhenDoneWorkerFixtures) {
  it.effect("settles only When done threads while every settlement rule is off", () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse(NOW));
        // Finished a minute ago, so only When done can settle it.
        const always = makeThread("always", {
          status: "completed",
          latestRunId: RunId.make("run-always"),
          latestUserMessageAt: DateTime.makeUnsafe("2026-08-28T11:58:00.000Z"),
          latestRunCompletedAt: DateTime.makeUnsafe("2026-08-28T11:59:00.000Z"),
          autoSettleAlwaysAt: DateTime.makeUnsafe("2026-08-21T00:00:00.000Z"),
        });
        const follow = makeThread("follow-settings");
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([always, follow]),
          settings: {
            ...DEFAULT_SERVER_SETTINGS,
            sidebarAutoSettleAfterDays: null,
            sidebarAutoSettleOnMerge: false,
          },
        });
        yield* Effect.gen(function* () {
          const service = yield* ThreadSettlementService.ThreadSettlementServiceV2;
          yield* startHarness(service, fixture.activation, fixture.snapshotReads);
          const commands = yield* Ref.get(fixture.commands);
          expect(commands.map((command) => command.threadId)).toEqual([always.id]);
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
  );
}
