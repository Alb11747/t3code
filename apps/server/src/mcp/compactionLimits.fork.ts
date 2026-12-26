import type { OrchestrationV2AppThread } from "@t3tools/contracts/orchestrationV2";
import { resolveCompactionLimits } from "@t3tools/contracts/resolveCompactionLimits.fork";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { priorityMarkConflict, upgradePriorityMark } from "./priorityArgument.fork.ts";

type Arguments = Record<string, unknown>;

const AnyArguments = Schema.Record(Schema.String, Schema.Unknown);

/** Accept older priority and account move arguments before checking advertised names. */
export const withOlderArguments = (toolName: string, accepted: typeof AnyArguments) =>
  AnyArguments.check(Schema.makeFilter((input) => priorityMarkConflict(toolName, input))).pipe(
    Schema.decodeTo(
      accepted,
      SchemaTransformation.transform({
        decode: ({ dropThinking: _, ...input }: Arguments) => upgradePriorityMark(toolName, input),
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
