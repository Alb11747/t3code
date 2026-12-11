import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import type { OrchestratorV2Shape } from "./Orchestrator.ts";

/** Long enough that a store outage does not spin; the catch-up covers what the gap missed. */
export const DOMAIN_EVENT_RESUBSCRIBE_DELAY = Duration.seconds(10);

/**
 * Fork: reacts to every domain event from now on and, unlike a bare `runForEach`, survives a
 * failed event stream. Each resubscription captures its start before `catchUp` runs, so the
 * catch-up (a recovery scan) covers events lost in the gap and later ones replay in order.
 * A stream that ends without failing stops the watch, as before.
 */
export const watchDomainEvents = Effect.fn("DomainEventWatch.watch")(function* <R>(
  orchestrator: Pick<OrchestratorV2Shape, "streamDomainEvents" | "domainEventsFromNow">,
  options: { readonly name: string; readonly catchUp: Effect.Effect<void, never, R> },
  onEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<unknown, never, R>,
) {
  let resubscribed = false;
  for (;;) {
    const ended = yield* Effect.gen(function* () {
      const events = resubscribed
        ? yield* orchestrator.domainEventsFromNow
        : orchestrator.streamDomainEvents;
      if (resubscribed) yield* options.catchUp;
      yield* Stream.runForEach(events, onEvent);
    }).pipe(
      Effect.as(true),
      Effect.catchCause((cause) =>
        // Shutdown interrupts the watch; only a real failure resubscribes.
        Cause.hasInterruptsOnly(cause)
          ? Effect.failCause(cause)
          : Effect.logWarning(`${options.name} event stream failed; resubscribing`, {
              cause,
            }).pipe(Effect.as(false)),
      ),
    );
    if (ended) return;
    yield* Effect.sleep(DOMAIN_EVENT_RESUBSCRIBE_DELAY);
    resubscribed = true;
  }
});
