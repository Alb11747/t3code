import * as Context from "effect/Context";
import * as Effect from "effect/Effect";

// Only the server reminder client supplies this last check. A peer cannot set it on a command.
export const reminderGuard = Context.Reference<Effect.Effect<boolean>>("t3/compactReminderGuard", {
  defaultValue: () => Effect.succeed(true),
});
