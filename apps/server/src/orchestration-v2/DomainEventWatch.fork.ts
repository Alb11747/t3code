import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import type { OrchestratorV2Shape } from "./Orchestrator.ts";

/** Long enough that a store outage does not spin; the catch-up covers what the gap missed. */
export const DOMAIN_EVENT_RESUBSCRIBE_DELAY = Duration.seconds(10);

/**
 * Fork: reacts to domain events from now on, except streamed message, node and turn-item updates.
 * Survives a failed stream: each subscription captures its start before `catchUp` runs, so that
 * recovery scan covers events from before it and later ones replay in order.
 * A stream that ends without failing stops the watch.
 */
export const watchDomainEvents = Effect.fn("DomainEventWatch.watch")(function* <R>(
  orchestrator: Pick<OrchestratorV2Shape, "domainEventsFromNow">,
  options: { readonly name: string; readonly catchUp: Effect.Effect<void, never, R> },
  onEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<unknown, never, R>,
) {
  for (;;) {
    const ended = yield* Effect.gen(function* () {
      const events = yield* orchestrator.domainEventsFromNow("lifecycle");
      yield* options.catchUp;
      yield* Stream.runForEach(events, onEvent);
    }).pipe(
      Effect.as(true),
      // Shutdown interrupts the watch; only a real failure resubscribes.
      Effect.catchCauseIf(
        (cause) => !Cause.hasInterruptsOnly(cause),
        (cause) =>
          Effect.logWarning(`${options.name} event stream failed; resubscribing`, { cause }).pipe(
            Effect.as(false),
          ),
      ),
    );
    if (ended) return;
    yield* Effect.sleep(DOMAIN_EVENT_RESUBSCRIBE_DELAY);
  }
});
