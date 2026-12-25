import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ProviderSessionManager from "./ProviderSessionManager.ts";

/**
 * Fork: whether the thread's live provider process still sends the other Coordinator mark, so a
 * change waits for its next restart. False without a live process (after a T3 restart, too): the
 * next one starts with the stored mark.
 */
export const routerCoordinatorPending = Effect.fn("RouterCoordinator.pending")(function* (
  projection: Pick<OrchestrationV2ThreadProjection, "thread" | "providerThreads">,
) {
  const sessions = yield* Effect.serviceOption(ProviderSessionManager.ProviderSessionManagerV2);
  const providerThread = projection.providerThreads.find(
    (candidate) => candidate.id === projection.thread.activeProviderThreadId,
  );
  if (Option.isNone(sessions) || providerThread?.providerSessionId == null) return false;
  const session = yield* sessions.value
    .get(providerThread.providerSessionId)
    .pipe(Effect.orElseSucceed(() => Option.none()));
  const pending = Option.getOrUndefined(session)?.routerCoordinatorPendingForThread;
  if (pending === undefined) return false;
  return yield* pending(providerThread, projection.thread.routerCoordinator === true).pipe(
    Effect.orElseSucceed(() => false),
  );
});
