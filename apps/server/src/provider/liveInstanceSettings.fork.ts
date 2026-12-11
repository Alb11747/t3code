import type { ProviderInstanceConfig } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

/**
 * Fork: an instance's config as currently saved, for the keys `withoutLiveProviderConfig` leaves
 * out of the rebuild comparison, so changing one applies without ending the instance's turns.
 * Saved settings drop default values, so a missing instance or config decodes to the defaults.
 * Falls back to the config the instance was built with when settings are unreadable or invalid.
 */
export const liveInstanceSettings = <A, I, E>(
  settings:
    | {
        readonly getSettings: Effect.Effect<
          { readonly providerInstances: Readonly<Record<string, ProviderInstanceConfig>> },
          E
        >;
      }
    | undefined,
  schema: Schema.Codec<A, I>,
  instanceId: string,
  built: A,
): Effect.Effect<A> => {
  if (settings === undefined) return Effect.succeed(built);
  const decode = Schema.decodeUnknownOption(schema);
  return settings.getSettings.pipe(
    Effect.map(({ providerInstances }) => {
      const instance = Object.hasOwn(providerInstances, instanceId)
        ? providerInstances[instanceId]
        : undefined;
      return Option.getOrElse(decode(instance?.config ?? {}), () => built);
    }),
    Effect.orElseSucceed(() => built),
  );
};
