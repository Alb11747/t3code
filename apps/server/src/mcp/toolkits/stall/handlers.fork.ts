import { ClaudeKeepWarmActionError, ROUTER_PIN_MAY_LINGER } from "@t3tools/contracts";
import { backgroundWorkWaitNotice } from "../../../orchestration-v2/BackgroundWorkWait.fork.ts";
import * as Effect from "effect/Effect";

import * as ClaudeKeepWarmActions from "../../../orchestration-v2/ClaudeKeepWarmActions.fork.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.fork.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { readCaller, threadNotFound, unavailable } from "../../threadAccess.ts";
import { StallToolkit } from "./tools.fork.ts";

const make = Effect.gen(function* () {
  const keepWarmActions = yield* ClaudeKeepWarmActions.make;
  const threadAccounts = yield* ThreadAccountService.ThreadAccounts;
  return {
    t3_thread_stall_action: McpToolAccess.writesThreads(
      (input) => [input.threadId],
      // Same grant as the client RPC's operate scope: a credential that can control threads.
      (input) =>
        Effect.gen(function* () {
          const { scope, threads } = yield* readCaller();
          // A linked environment's thread ID misses here, and must not read as a hold that ended.
          const target = yield* threads
            .getThreadShell(input.threadId)
            .pipe(Effect.mapError(unavailable));
          if (target === null || target.deletedAt !== null)
            return yield* threadNotFound(
              threads,
              scope,
              input.threadId,
              `Thread ${input.threadId} was not found.`,
            );
          if (input.action !== "release" && ClaudeKeepWarmActions.hasReleaseOptions(input))
            return yield* new ClaudeKeepWarmActionError({
              threadId: input.threadId,
              detail: "Release options only apply to release.",
            });
          if (input.action === "compact" && input.account !== undefined) {
            if (input.forMinutes !== undefined || input.untilReset !== undefined) {
              return yield* new ClaudeKeepWarmActionError({
                threadId: input.threadId,
                detail: "Use either forMinutes or untilReset on release.",
              });
            }
            // Stops a warm stall's turn, compacts on the warm account, then continues on `account`.
            const accountMove = yield* threadAccounts.move({
              threadId: input.threadId,
              account: input.account,
              requireCompaction: true,
              ...(input.dropThinking === undefined ? {} : { dropThinking: input.dropThinking }),
            });
            return { threadId: input.threadId, action: input.action, accountMove };
          }
          const warning =
            input.action === "switch" &&
            input.account !== undefined &&
            input.forMinutes === undefined &&
            input.untilReset !== true
              ? // A keep-warm hold's turn stops and continues there; a pin hold's request just moves.
                yield* threadAccounts.set({
                  threadId: input.threadId,
                  account: input.account,
                  ...(input.dropThinking === undefined ? {} : { dropThinking: input.dropThinking }),
                })
              : yield* keepWarmActions.run(input);
          const work =
            input.action === "switch" && warning === undefined
              ? yield* threadAccounts.workBlockingMove(input.threadId)
              : [];
          return {
            threadId: input.threadId,
            action: input.action,
            ...(warning === "pin-may-linger"
              ? { accountWarning: ROUTER_PIN_MAY_LINGER }
              : work.length > 0
                ? { accountWarning: backgroundWorkWaitNotice(work) }
                : {}),
          };
        }),
    ),
    // Touches threads it discovers, not ones the caller names, so it needs the owner's access.
    t3_account_run_now: McpToolAccess.writesOwnerWork("run an account's held threads", (input) =>
      keepWarmActions.releaseAccount(input),
    ),
  } satisfies McpToolAccess.Handlers<typeof StallToolkit.tools>;
});

export const layer = McpToolAccess.toLayer(StallToolkit, make);
