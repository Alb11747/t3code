import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

type Classifier = (threadId: ThreadId) => Effect.Effect<boolean>;

/**
 * Fork: whether an idle thread is in idle compaction's waiting tier. IdleCompactionService registers
 * the classifier at start; ProviderSessionManager reads it here because it is built before the
 * scheduled-task and orchestrator services the classifier needs.
 */
export class IdleWaitingThreads extends Context.Service<
  IdleWaitingThreads,
  {
    readonly register: <E>(classify: (threadId: ThreadId) => Effect.Effect<boolean, E>) => void;
    /** False until a classifier is registered and when it fails, so idle timers keep their defaults. */
    readonly isWaiting: Classifier;
  }
>()("t3/orchestration-v2/IdleWaitingThreads.fork/IdleWaitingThreads") {}

const make = Effect.sync(() => {
  let classifier: Classifier | undefined;
  const register = <E>(classify: (threadId: ThreadId) => Effect.Effect<boolean, E>) => {
    // Typed failures and defects fall back to the default timer; interrupts pass through.
    const fallBack = (cause: unknown) =>
      Effect.logWarning("idle waiting check failed; using the default idle timer", { cause }).pipe(
        Effect.as(false),
      );
    classifier = (threadId) =>
      classify(threadId).pipe(Effect.catch(fallBack), Effect.catchDefect(fallBack));
  };
  const isWaiting = Effect.fn("IdleWaitingThreads.isWaiting")(function* (threadId: ThreadId) {
    return classifier === undefined ? false : yield* classifier(threadId);
  });
  return IdleWaitingThreads.of({ register, isWaiting });
});

export const layer = Layer.effect(IdleWaitingThreads, make);
