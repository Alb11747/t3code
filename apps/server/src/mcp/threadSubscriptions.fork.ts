// Fork: reading and changing a thread's report subscriptions for `t3_thread_configure`.
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  sameSubscription,
  type ThreadSubscription,
} from "@t3tools/contracts/threadSubscriptions.fork";
import { threadSubscriptionBlockReason } from "@t3tools/contracts/threadSubscriptionAccess.fork";
import * as Effect from "effect/Effect";

import type { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { assertSameLink } from "./linkOrigin.ts";
import { readThreadAddressLink } from "./mcpAddresses.fork.ts";
import { assertTargetWithinLimits, type Caller } from "./threadAccess.ts";

type Threads = Pick<ThreadManagementService["Service"], "getThreadShell" | "getSubscriptions">;

const unreadable = () =>
  new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: "The thread's subscriptions could not be read.",
  });

export const readSubscriptions = Effect.fn("mcp.readSubscriptions")(function* (
  listener: OrchestrationV2ThreadShell,
  threads: Threads,
) {
  const subscribeTo = yield* Effect.forEach(listener.subscribeTo ?? [], (entry) =>
    entry.environmentId !== undefined
      ? Effect.succeed(entry)
      : threads.getThreadShell(entry.threadId).pipe(
          Effect.map((source) => {
            const blocked = threadSubscriptionBlockReason(listener, source);
            return blocked === undefined ? entry : { ...entry, blocked };
          }),
        ),
  );
  return {
    subscribeTo,
    subscriptionDeliverWithinMinutes: listener.subscriptionDeliverWithinMinutes ?? null,
    subscribers: (yield* threads.getSubscriptions).listenersOf(listener.id),
  };
}, Effect.mapError(unreadable));

/**
 * The entries to save. A new source must be one the caller may use, as for `reportTo`; the save
 * itself checks the two threads against each other.
 */
export const resolveSubscribeTo = Effect.fn("mcp.resolveSubscribeTo")(function* (
  requested: ReadonlyArray<ThreadSubscription>,
  listener: Pick<OrchestrationV2ThreadShell, "subscribeTo">,
  caller: Pick<Caller, "scope" | "limits"> & {
    readonly caller: Pick<OrchestrationV2ThreadShell, "linkOrigin"> | undefined;
  },
  threads: Threads,
) {
  return yield* Effect.forEach(requested, (entry) =>
    Effect.gen(function* () {
      const link = readThreadAddressLink(entry.threadId);
      const threadId: ThreadId = link?.threadId ?? entry.threadId;
      const environmentId = entry.environmentId ?? link?.environmentId ?? undefined;
      if (link?.environmentId != null && link.environmentId !== environmentId)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "The subscription link and environmentId disagree.",
        });
      if (environmentId !== undefined && environmentId !== caller.scope.environmentId)
        return { threadId, environmentId };
      if (!listener.subscribeTo?.some((kept) => sameSubscription(kept, { threadId }))) {
        const source = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unreadable));
        if (source !== null) {
          yield* assertSameLink(caller, source);
          yield* assertTargetWithinLimits(caller.limits, source);
        }
      }
      return { threadId };
    }),
  );
});
