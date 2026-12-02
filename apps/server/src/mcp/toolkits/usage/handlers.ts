import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

import * as ThreadAccountService from "../../../usage/ThreadAccountService.ts";
import * as UsageLimitSources from "../../../usage/UsageLimitSources.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { readCaller, readThread } from "../../threadAccess.ts";
import { formatUsage } from "./formatUsage.ts";
import { UsageToolkit } from "./tools.ts";

const missing = (name: string) =>
  new OrchestratorMcpFailure({
    code: "invalid_request",
    message: `This action needs \`${name}\`.`,
  });

const make = Effect.gen(function* () {
  const accounts = yield* ThreadAccountService.ThreadAccounts;
  const sources = yield* UsageLimitSources.UsageLimitSources;
  const done = { done: true } as const;
  return {
    t3_usage: McpToolAccess.either(
      (input) => (input.action ?? "read") === "read",
      McpToolAccess.reads((input) =>
        Effect.gen(function* () {
          yield* readCaller();
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const threadId =
            input.threadId === undefined && scope.thread === undefined
              ? undefined
              : (yield* readThread(input.threadId)).projection.thread.id;
          const usage = yield* accounts.usage({
            ...(input.detail === undefined ? {} : { detail: input.detail }),
            ...(input.sourceId === undefined ? {} : { sourceId: input.sourceId }),
            ...(threadId === undefined ? {} : { threadId }),
          });
          return input.detail ? usage : formatUsage(usage, yield* Clock.currentTimeMillis);
        }),
      ),
      McpToolAccess.either(
        (input) => input.action === "expected-reset" || input.action === "codex-credit-protection",
        McpToolAccess.writesEnvironment((input) =>
          Effect.gen(function* () {
            yield* McpInvocationContext.requireThreadScope(
              yield* McpInvocationContext.McpInvocationContext,
              "Changing Codex quota controls",
            );
            if (input.sourceId === undefined) return yield* missing("sourceId");
            const update = sources.updateCodexCreditPolicy;
            if (update === undefined) {
              return yield* new OrchestratorMcpFailure({
                code: "provider_unavailable",
                message: "The selected hub does not support Codex credit protection.",
              });
            }
            let change: NonNullable<Parameters<typeof update>[1]>;
            if (input.action === "codex-credit-protection") {
              if (input.enabled === undefined) return yield* missing("enabled");
              change = { method: "PUT", body: { enabled: input.enabled } };
            } else {
              const reset = input.expectedReset;
              if (reset === undefined) return yield* missing("expectedReset");
              change = {
                method: reset.clear ? "DELETE" : "PUT",
                body: {
                  expected_reset: {
                    ...(input.account ? { account: input.account } : {}),
                    window: reset.window,
                    ...(reset.expectedAt === undefined ? {} : { expected_at: reset.expectedAt }),
                    ...(reset.date === undefined ? {} : { date: reset.date }),
                    ...(reset.timezone === undefined ? {} : { timezone: reset.timezone }),
                    ...(reset.source === undefined ? {} : { source: reset.source }),
                  },
                },
              };
            }
            return yield* update(input.sourceId, change).pipe(
              Effect.mapError(
                (error) =>
                  new OrchestratorMcpFailure({
                    code: "provider_unavailable",
                    message: error.detail,
                  }),
              ),
            );
          }),
        ),
        McpToolAccess.either(
          (input) => input.action === "refresh",
          // The RPC needs provider management: a refresh sends the source's management key and can
          // run the provider's CLI. Only a full-access T3 thread stands in for that, even under a
          // lower runtime-mode ceiling.
          McpToolAccess.writesEnvironment((input) =>
            Effect.gen(function* () {
              yield* McpInvocationContext.requireThreadScope(
                yield* McpInvocationContext.McpInvocationContext,
                "Refreshing provider quota readings",
              );
              if (input.sourceId === undefined) return yield* missing("sourceId");
              if (input.accountId === undefined) return yield* missing("accountId");
              return yield* sources
                .refreshHttpQuota({ sourceId: input.sourceId, accountId: input.accountId })
                .pipe(
                  Effect.mapError(
                    (error) =>
                      new OrchestratorMcpFailure({
                        code: "provider_unavailable",
                        message: error.detail,
                      }),
                  ),
                );
            }),
          ),
          McpToolAccess.either(
            (input) => input.action === "margin",
            // A margin override changes one thread's routing, like pinning it.
            McpToolAccess.writesThreads(
              (input) => [input.threadId],
              (input) =>
                Effect.gen(function* () {
                  if (input.headroomScale === undefined) return yield* missing("headroomScale");
                  const { projection } = yield* readThread(input.threadId);
                  yield* accounts.margin({
                    threadId: projection.thread.id,
                    headroomScale: input.headroomScale,
                    ...(input.until === undefined ? {} : { until: input.until }),
                  });
                  return done;
                }),
            ),
            // Steers, ends and redemptions act on accounts every thread shares, not on one thread.
            McpToolAccess.writes(
              (input) =>
                Effect.gen(function* () {
                  if (input.action === "redeem") {
                    // Plan mode makes no lasting changes, and a redeemed reset cannot be undone.
                    if ((yield* readCaller()).limits.interactionMode === "plan") {
                      return yield* new OrchestratorMcpFailure({
                        code: "interaction_mode_escalation_denied",
                        message: "A plan-mode thread cannot redeem reset credits.",
                      });
                    }
                    const credit = input.creditId === undefined ? {} : { creditId: input.creditId };
                    if (input.instanceId !== undefined) {
                      return yield* accounts.redeem({ instanceId: input.instanceId, ...credit });
                    }
                    if (!input.account) {
                      return yield* new OrchestratorMcpFailure({
                        code: "invalid_request",
                        message: "This action needs `instanceId` or `account`.",
                      });
                    }
                    return yield* accounts.redeem({ account: input.account, ...credit });
                  }
                  if (input.action === "end") {
                    if (!input.account) return yield* missing("account");
                    if (input.endsAt === undefined) return yield* missing("endsAt");
                    yield* accounts.end({ account: input.account, endsAt: input.endsAt });
                    return done;
                  }
                  if (input.account === undefined) return yield* missing("account");
                  yield* accounts.steer({
                    account: input.account,
                    ...(input.provider === undefined ? {} : { provider: input.provider }),
                  });
                  return done;
                }),
              { linkedCallers: { refused: "change this environment's accounts" } },
            ),
          ),
        ),
      ),
    ),
  } satisfies McpToolAccess.Handlers<typeof UsageToolkit.tools>;
});

export const layer = McpToolAccess.toLayer(UsageToolkit, make);
