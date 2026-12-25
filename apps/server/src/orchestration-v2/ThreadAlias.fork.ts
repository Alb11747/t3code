// A scheduled task stores its alias until it fires. Resolve with the host's
// current map, or with an accepted receipt when replaying the same delivery.
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { ServerSettingsService } from "../serverSettings.ts";
import type { CommandReceiptStoreV2Error } from "./CommandReceiptStore.ts";

class ThreadAliasError extends Schema.TaggedError<ThreadAliasError>()("ThreadAliasError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {}

export const isThreadAlias = (value: string): boolean => value.startsWith("@");

export function threadForBinding(
  aliases: Readonly<Record<string, ThreadId>>,
  binding: ThreadId | null,
): ThreadId | null {
  if (binding === null || !isThreadAlias(binding)) return binding;
  const target = Object.hasOwn(aliases, binding) ? aliases[binding] : undefined;
  return target !== undefined && !isThreadAlias(target) ? target : null;
}

export const resolveThreadAlias = Effect.fn("resolveThreadAlias")(function* (
  alias: string,
  acceptedThread?: Effect.Effect<ThreadId | null, CommandReceiptStoreV2Error>,
) {
  if (acceptedThread !== undefined) {
    const target = yield* acceptedThread.pipe(
      Effect.mapError(
        (cause) => new ThreadAliasError({ message: "Could not read the delivery receipt.", cause }),
      ),
    );
    if (target !== null) return target;
  }
  const settings = yield* Effect.serviceOption(ServerSettingsService);
  if (Option.isNone(settings))
    return yield* new ThreadAliasError({ message: "Thread alias settings are unavailable." });
  const { threadAliases: aliases } = yield* settings.value.getSettings.pipe(
    Effect.mapError(
      (cause) => new ThreadAliasError({ message: "Could not read thread alias settings.", cause }),
    ),
  );
  const target = threadForBinding(aliases, ThreadId.make(alias));
  if (target === null) {
    return yield* new ThreadAliasError({
      message: `Thread alias ${alias} has no concrete thread target.`,
    });
  }
  return target;
});
