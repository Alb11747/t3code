import type { HandlersFixtures } from "./handlers.test.ts";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import { ThreadAccountError } from "@t3tools/contracts/threadAccount.fork";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import { launchPeer } from "../../launchPeer.fork.testkit.ts";
import { forwardedLaunchOwner } from "../../reportTo.fork.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as ProjectHandlers from "./handlers.ts";
import { ProjectToolkit } from "./tools.ts";

export function runHandlersForkSuite({ clientLaunchHarness }: HandlersFixtures) {
  it.effect("checks a linked owner before launching and keeps it on replay", () =>
    Effect.gen(function* () {
      const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
      const { projectId, dependencies } = clientLaunchHarness({
        runtimeModeCeiling: "full-access",
        linked: true,
        defaultRuntimeMode: "auto",
        launched,
      });
      const home = EnvironmentId.make("home");
      const id = ThreadId.make("owner");
      const { peer, layer } = launchPeer();
      const built = yield* Layer.build(
        McpToolAccess.HandlersLayer.layer(ProjectHandlers.layer).pipe(
          Layer.provideMerge(layer),
          Layer.provideMerge(dependencies),
        ),
      );
      const toolkit = yield* ProjectToolkit.pipe(Effect.provideContext(built));
      const launch = (reportTo: string, clientRequestId: string) =>
        toolkit
          .handle("t3_thread_launch", {
            title: "Work",
            projectId,
            message: "Start.",
            clientRequestId,
            reportTo,
          })
          .pipe(
            Stream.unwrap,
            Stream.runCollect,
            Effect.map((result) => result.at(-1)?.result),
            Effect.provideContext(built),
          );
      const link = "<t3-thread://v2/home/owner>";
      expect(yield* launch(link, "refused")).toMatchObject({ code: "invalid_request" });
      expect(launched).toHaveLength(0);
      peer.archived = false;
      for (const address of ["caller", id, link]) {
        const scoped = yield* forwardedLaunchOwner(address, home, id);
        const result = yield* launch(scoped, address);
        expect(launched.at(-1)).toMatchObject({
          reportTo: { environmentId: home, threadId: id },
          initialMessage: { text: "Start." },
        });
        peer.archived = true;
        expect(yield* launch(scoped, address)).toEqual(result);
        peer.archived = false;
      }
      expect(peer.calls).toHaveLength(4);
      for (const call of peer.calls)
        expect(call).toMatchObject({
          tool: "t3_peer_report_to",
          environmentId: home,
          arguments: { threadId: id, reporterModes: { runtimeMode: "auto" } },
        });
    }).pipe(Effect.scoped),
  );

  it.effect.each([
    { before: "preparing", after: "running" },
    { before: "starting", after: "completed" },
  ] as const)(
    "reports the launch run as $after when observation advances it from $before",
    ({ before, after }) =>
      Effect.gen(function* () {
        const observing = yield* Deferred.make<void>();
        const advanced = yield* Deferred.make<void>();
        const runId = RunId.make("run:launch-receipt");
        let didAdvance = false;
        const { projectId, dependencies } = clientLaunchHarness({
          runtimeModeCeiling: "auto",
          launched: [],
          initialRun: { id: runId, status: before },
          serving: ({ evidence }) =>
            Effect.succeed({ serving: evidence === "started" ? "pro@example.com" : null }),
          startupQueries: {
            getThreadEventSequence: () => Effect.succeed(0),
            getThreadRecords: () =>
              Effect.sync(
                () =>
                  ({
                    runs: [
                      {
                        id: runId,
                        status: didAdvance ? after : before,
                        activeAttemptId:
                          didAdvance && after === "running" ? "attempt:launch" : null,
                        rootNodeId: "node:launch",
                      },
                    ],
                    providerTurns:
                      didAdvance && after === "running"
                        ? [
                            {
                              runAttemptId: "attempt:launch",
                              nodeId: "node:launch",
                              startedAt: "2026-12-03T00:00:00.000Z",
                              status: "running",
                              nativeTurnRef: { driver: "codex", strength: "strong" },
                            },
                          ]
                        : [],
                  }) as never,
              ),
            streamStoredEventsFrom: () =>
              Stream.fromEffect(
                Deferred.succeed(observing, undefined).pipe(
                  Effect.andThen(Deferred.await(advanced)),
                  Effect.as({ event: { type: "run.updated", runId } } as never),
                ),
              ),
          },
        });
        const toolkit = yield* ProjectToolkit.pipe(
          Effect.provide(
            McpToolAccess.HandlersLayer.layer(ProjectHandlers.layer).pipe(
              Layer.provide(dependencies),
            ),
          ),
        );
        const receipt = yield* toolkit
          .handle("t3_thread_launch", { title: "Work", projectId, message: "Start." })
          .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(dependencies), Effect.forkScoped);
        yield* Effect.raceFirst(
          Deferred.await(observing),
          Fiber.join(receipt).pipe(Effect.andThen(Effect.die("Launch did not observe its run."))),
        );
        didAdvance = true;
        yield* Deferred.succeed(advanced, undefined);
        expect((yield* Fiber.join(receipt)).at(-1)?.result).toMatchObject({
          runId,
          status: after,
          startOutcome: { state: "started", account: { serving: "pro@example.com" } },
        });
      }),
  );

  it.effect("a worker inherits tool overrides and routes automatically", () =>
    Effect.gen(function* () {
      const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
      const toolOverrides = { mcpServers: { github: true }, skills: { "grill-me": false } };
      const { projectId, dependencies } = clientLaunchHarness({
        runtimeModeCeiling: "full-access",
        launched,
        callerThread: {
          id: ThreadId.make("thread:bot"),
          projectId: ProjectId.make("project:client-target"),
          modelSelection: {
            instanceId: ProviderInstanceId.make("claudeAgent"),
            model: "claude-opus",
          },
          runtimeMode: "full-access",
          interactionMode: "default",
          toolOverrides,
          accountChoice: {
            sourceId: UsageLimitSourceId.make("hub"),
            account: RouterAccountAlias.make("account-1111111111111111"),
            stall: true,
            instanceId: ProviderInstanceId.make("claudeAgent"),
          },
          providerInstanceId: ProviderInstanceId.make("claudeAgent"),
          activeRunId: "run:bot",
          archivedAt: null,
          deletedAt: null,
        } as unknown as OrchestrationV2ThreadShell,
      });
      const toolkit = yield* ProjectToolkit.pipe(
        Effect.provide(
          McpToolAccess.HandlersLayer.layer(ProjectHandlers.layer).pipe(
            Layer.provide(dependencies),
          ),
        ),
      );
      const result = yield* toolkit
        .handle("t3_thread_launch", { projectId, title: "Worker" })
        .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(dependencies));

      expect(result.at(-1)?.result).toMatchObject({ projectId });
      expect(launched[0]?.toolOverrides).toEqual(toolOverrides);
      expect(launched[0]).not.toHaveProperty("accountChoice");
    }),
  );

  it.effect("a launch stores its account on the new thread, resolved once before it starts", () =>
    Effect.gen(function* () {
      const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];
      // Flipped after the first launch: its replay must not resolve the account again.
      const hub = { renamed: false };
      const { projectId, dependencies } = clientLaunchHarness({
        runtimeModeCeiling: "auto",
        launched,
        launchChoice: ({ instanceId, account, stall, coordinator }) =>
          Effect.suspend(() =>
            hub.renamed || account !== "spare@example.com"
              ? Effect.fail(new ThreadAccountError({ detail: `No account "${account}".` }))
              : Effect.succeed({
                  sourceId: UsageLimitSourceId.make("hub"),
                  account: RouterAccountAlias.make("account-2222222222222222"),
                  stall: stall ?? coordinator !== true,
                  instanceId,
                }),
          ),
      });
      const toolkit = yield* ProjectToolkit.pipe(
        Effect.provide(
          McpToolAccess.HandlersLayer.layer(ProjectHandlers.layer).pipe(
            Layer.provide(dependencies),
          ),
        ),
      );
      const launch = (params: Record<string, unknown>) =>
        toolkit
          .handle("t3_thread_launch", { title: "Fix", projectId, message: "Fix it", ...params })
          .pipe(
            Stream.unwrap,
            Stream.runCollect,
            Effect.map((result) => result.at(-1)?.result),
            Effect.provide(dependencies),
          );

      expect(yield* launch({ account: "nobody@example.com" })).toMatchObject({
        code: "invalid_request",
        message: 'No account "nobody@example.com". No thread was created.',
      });
      expect(yield* launch({ waitWhenOut: true })).toMatchObject({
        message: "waitWhenOut needs an account. No thread was created.",
      });
      expect(yield* launch({ planUsageOnly: true, codexFunding: "inherit" })).toMatchObject({
        code: "invalid_request",
      });
      expect(launched).toHaveLength(0);

      const asked = {
        account: "spare@example.com",
        waitWhenOut: true,
        codexFunding: "allow-credits",
        codexQuotaWait: "return-error",
        clientRequestId: "acct",
      };
      yield* launch(asked);
      // ThreadLaunchService stores it before the first message, whose turn start pins it.
      expect(launched[0]?.accountChoice).toEqual({
        sourceId: "hub",
        account: "account-2222222222222222",
        stall: true,
        instanceId: "claudeAgent",
      });
      expect(launched[0]).toMatchObject({
        codexFunding: "allow-credits",
        codexQuotaWait: "return-error",
      });
      // Left out, the account service decides whether the thread waits.
      yield* launch({ account: "spare@example.com" });
      yield* launch({ account: "spare@example.com", priority: true });
      expect(launched.splice(1).map((input) => input.accountChoice?.stall)).toEqual([true, false]);
      hub.renamed = true;
      yield* launch(asked);
      expect(launched).toHaveLength(2);
      expect(launched[1]?.threadId).toBe(launched[0]?.threadId);
      expect(launched[1]).not.toHaveProperty("accountChoice");
    }),
  );
}
