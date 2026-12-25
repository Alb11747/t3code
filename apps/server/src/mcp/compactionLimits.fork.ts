import type { OrchestrationV2AppThread } from "@t3tools/contracts/orchestrationV2";
import { resolveCompactionLimits } from "@t3tools/contracts/resolveCompactionLimits.fork";
import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { priorityMarkConflict, upgradePriorityMark } from "./priorityArgument.fork.ts";

type Arguments = Record<string, unknown>;

/**
 * Older linked environments, and agents repeating an older call, send `compactionThreshold` (or
 * its alias `autoCompactLimit`) and `codexNativeAutoCompactLimit`. The first becomes only the
 * reminder: on Claude it was also a provider limit, which nobody asks for by that name now.
 */
function upgradeFields(input: Arguments): Arguments {
  const {
    compactionThreshold,
    autoCompactLimit,
    codexNativeAutoCompactLimit: provider,
    ...rest
  } = input;
  // Null clears a limit, so only a missing name falls through to its alias.
  const reminder = compactionThreshold === undefined ? autoCompactLimit : compactionThreshold;
  if (reminder === undefined && provider === undefined) return input;
  return {
    ...rest,
    compactionLimits: {
      ...(reminder === undefined ? {} : { reminder }),
      ...(provider === undefined ? {} : { provider }),
      ...(Predicate.isObject(rest.compactionLimits) ? rest.compactionLimits : {}),
    },
  };
}

const upgradeTarget = (input: Arguments): Arguments =>
  Predicate.isObject(input.target)
    ? { ...input, target: upgradeFields(input.target as Arguments) }
    : input;

/** Renames the older limits where tools take them: the call, its `target`, or each thread's. */
export function upgradeCompactionArguments(input: Arguments): Arguments {
  const upgraded = upgradeTarget(upgradeFields(input));
  return Array.isArray(upgraded.threads)
    ? {
        ...upgraded,
        threads: upgraded.threads.map((thread: unknown) =>
          Predicate.isObject(thread) ? upgradeTarget(thread as Arguments) : thread,
        ),
      }
    : upgraded;
}

const AnyArguments = Schema.Record(Schema.String, Schema.Unknown);

/**
 * Runs before `accepted`, which refuses argument names the tool does not advertise. The same older
 * callers also send `dropThinking` with an account move, which no longer needs it.
 */
export const withOlderArguments = (toolName: string, accepted: typeof AnyArguments) =>
  AnyArguments.check(Schema.makeFilter((input) => priorityMarkConflict(toolName, input))).pipe(
    Schema.decodeTo(
      accepted,
      SchemaTransformation.transform({
        decode: ({ dropThinking: _, ...input }: Arguments) =>
          upgradePriorityMark(toolName, upgradeCompactionArguments(input)),
        encode: (input: Arguments) => input,
      }),
    ),
  );

/** Each limit as the thread saved it, as it applies, and where it comes from. */
export const readThreadCompactionLimits = Effect.fn("Mcp.readThreadCompactionLimits")(function* (
  thread: OrchestrationV2AppThread,
) {
  const { compactionRules, providerInstances } = yield* (yield* ServerSettingsService).getSettings;
  const { instanceId, model } = thread.modelSelection;
  const provider = (yield* (yield* ProviderRegistry.ProviderRegistry).getProviders).find(
    (candidate) => candidate.instanceId === instanceId,
  );
  return resolveCompactionLimits({
    thread,
    rules: compactionRules,
    // A built-in instance needs no settings entry; its ID is its driver.
    driver: provider?.driver ?? providerInstances[instanceId]?.driver ?? instanceId,
    providerInstanceId: instanceId,
    model,
    models: provider?.models ?? [],
  });
});
