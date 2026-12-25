import type { ProviderInstanceConfig } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

// Warn once per saved config object, not on every turn that reads it.
const warnedConfigs = new WeakSet<object>();

/**
 * Fork: an instance's saved config, for keys `withoutLiveProviderConfig` exempts from rebuilds.
 * A missing instance or config decodes to defaults (saved settings drop them). Unreadable or
 * invalid settings keep the built config, so a bad hand edit applies only after a restart.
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
    Effect.flatMap(({ providerInstances }) => {
      const instance = Object.hasOwn(providerInstances, instanceId)
        ? providerInstances[instanceId]
        : undefined;
      const config = instance?.config ?? {};
      const decoded = decode(config);
      if (Option.isSome(decoded)) return Effect.succeed(decoded.value);
      if (typeof config !== "object" || config === null || warnedConfigs.has(config)) {
        return Effect.succeed(built);
      }
      warnedConfigs.add(config);
      return Effect.logWarning(
        "Saved provider config is invalid; keeping the values the instance was built with",
        { instanceId },
      ).pipe(Effect.as(built));
    }),
    Effect.orElseSucceed(() => built),
  );
};
