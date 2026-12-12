import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import type { OrchestratorV2Shape } from "./Orchestrator.ts";

/** Long enough that a store outage does not spin; the catch-up covers what the gap missed. */
export const DOMAIN_EVENT_RESUBSCRIBE_DELAY = Duration.seconds(10);

/**
 * Fork: unlike a bare `runForEach`, survives a failed event stream or `onEvent`. Each
 * resubscription subscribes before `catchUp` (a recovery scan; omit it when a sweep covers the
 * gap), so events replay in order. A stream that ends without failing stops the watch.
 */
export const watchDomainEvents = Effect.fn("DomainEventWatch.watch")(function* <E, R>(
  orchestrator: Pick<OrchestratorV2Shape, "streamDomainEvents" | "domainEventsFromNow">,
  options: { readonly name: string; readonly catchUp?: Effect.Effect<void, never, R> },
  onEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<unknown, E, R>,
) {
  let resubscribed = false;
  for (;;) {
    const ended = yield* Effect.gen(function* () {
      const events = resubscribed
        ? yield* orchestrator.domainEventsFromNow
        : orchestrator.streamDomainEvents;
      if (resubscribed && options.catchUp !== undefined) yield* options.catchUp;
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
    resubscribed = true;
  }
});
