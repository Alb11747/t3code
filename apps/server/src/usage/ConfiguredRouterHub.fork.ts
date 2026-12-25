import type { ServerSettings } from "@t3tools/contracts/settings";
import { instanceAccountHub } from "@t3tools/shared/usageLimits";

/** Uses the actual request endpoint, independent of snapshot refresh or account-list failures. */
export function isConfiguredRouterHub(
  baseUrl: string | undefined | null,
  sources: ServerSettings["usageLimitSources"],
): boolean {
  const url = URL.parse(baseUrl?.trim() ?? "");
  if (!url || !["https:", "http:"].includes(url.protocol)) return false;
  const hubs = Object.values(sources).flatMap((source) => {
    if (!source.enabled || source.kind !== "cliproxy") return [];
    const hub = URL.parse(source.url);
    return hub
      ? [
          {
            kind: source.kind,
            origin: hub.origin,
            endpoint: `${hub.origin}${hub.pathname.replace(/(\/management\.html)?\/*$/i, "").replace(/\/v1$/, "")}`,
          },
        ]
      : [];
  });
  const endpoint = `${url.origin}${url.pathname.replace(/\/+$/, "").replace(/\/v1$/, "")}`;
  return (
    instanceAccountHub({ auth: { status: "unknown", type: "customEndpoint", endpoint } }, hubs) !==
    null
  );
}
