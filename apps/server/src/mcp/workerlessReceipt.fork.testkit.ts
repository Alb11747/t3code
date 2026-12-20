import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { START_WAIT_MS } from "./RunStartOutcome.fork.ts";

// These fixtures have no provider worker to confirm startup. Expire only the receipt
// timer, leaving the peer's independent wait, retry and cancellation clocks intact.
export const withWorkerlessReceipts = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.clockWith((clock) =>
    Effect.provideService(effect, Clock.Clock, {
      ...clock,
      sleep: (duration) =>
        Duration.equals(duration, Duration.millis(START_WAIT_MS))
          ? Effect.void
          : clock.sleep(duration),
    }),
  );
