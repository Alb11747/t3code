import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as Schema from "effect/Schema";

const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

export const switchScope = Effect.gen(function* () {
  const env = yield* HostProcess.Environment;
  const namespace = env.T3_SWITCH_SHADOW_NAMESPACE;
  if (!namespace || !env.T3_SWITCH_SHADOW_LEADS) return;
  const identity = yield* Effect.serviceOption(ServerEnvironmentIdentity);
  if (Option.isNone(identity)) return;
  const environmentId = yield* identity.value.getEnvironmentId;
  const scope = encode([namespace, environmentId]);
  const leads = new Set(
    env.T3_SWITCH_SHADOW_LEADS.split(",")
      .map((id) => id.trim())
      .filter(Boolean),
  );
  return (threadId: string, expected = environmentId) =>
    leads.has(threadId) && expected === environmentId ? scope : undefined;
});
