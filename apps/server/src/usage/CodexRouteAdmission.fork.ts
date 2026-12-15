// oxlint-disable-next-line effecttsgo/node-builtin-import -- Keep management credentials out of holds.
import * as NodeCrypto from "node:crypto";
import * as Schema from "effect/Schema";

import { codexRouteBaseUrl } from "../provider/CodexProvider.ts";

const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

/**
 * Opaque identity of the hub source a hold was made against: its endpoint, management
 * credentials and unfiltered Codex pool. An unreadable pool has no identity.
 */
export function hubSourceIdentity(
  sourceId: string,
  endpoint: string,
  hub: { readonly url: string; readonly managementKey: string } | null,
  poolIdentity: string | undefined,
) {
  if (poolIdentity === undefined) return undefined;
  return NodeCrypto.createHash("sha256")
    .update(
      encode([sourceId, endpoint, hub?.url ?? null, hub?.managementKey ?? null, poolIdentity]),
    )
    .digest("hex")
    .slice(0, 32);
}

/** The model provider and base URL a Codex config sends turns to. */
export function codexRouteKey(config: Readonly<Record<string, unknown>>) {
  const provider = typeof config.model_provider === "string" ? config.model_provider : "openai";
  return encode([provider, codexRouteBaseUrl(config) ?? null]);
}
