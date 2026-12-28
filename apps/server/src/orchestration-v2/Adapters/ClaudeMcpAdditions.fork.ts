import * as NodeUtil from "node:util";
import type { ClaudeAgentSdkQueryOptions } from "./ClaudeAdapterSupport.ts";

type Servers = ClaudeAgentSdkQueryOptions["mcpServers"];

// Compare with the launch snapshot on every send. A newly added server can change
// while waiting, but even T3's own credential must still match what Claude received.
export function onlyAddsMcpServers(original: Servers, current: Servers) {
  return (
    original !== undefined &&
    current !== undefined &&
    Object.keys(current).length > Object.keys(original).length &&
    Object.entries(original).every(
      ([name, server]) =>
        Object.hasOwn(current, name) && NodeUtil.isDeepStrictEqual(server, current[name]),
    )
  );
}
