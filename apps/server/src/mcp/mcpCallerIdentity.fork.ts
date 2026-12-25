// Servers that give each thread different access (`McpHttpTransport.callerIdentity`). T3's gateway
// sends such a server its configured headers and the thread whose credential made the request. No
// agent holds those headers, so a server that checks a secret among them can trust the thread.
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Effect's Digest is effectful; a secret's name stays a plain function.
import * as NodeCrypto from "node:crypto";
import type { ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import type { McpProviderSessionTools } from "@t3tools/provider-core/server/mcpSession";

import type { McpThreadInvocationScope } from "./McpInvocationContext.ts";
import { agentTools } from "./resolveAgentTools.ts";

/** `T3-Caller-Thread: <environmentId>/<threadId>`, each URI-encoded. */
export const CALLER_THREAD_HEADER = "t3-caller-thread";

export const callerThread = (scope: McpThreadInvocationScope) =>
  [scope.environmentId, scope.thread.threadId].map(encodeURIComponent).join("/");

export const wantsCallerIdentity = ({ transport }: Pick<ResolvedMcpServer, "transport">) =>
  transport.type === "http" && transport.callerIdentity === true;

/**
 * Part of the name a stored header is found by. A server that asks for the caller trusts whoever
 * sends its headers, so they are stored for its `url` alone. An entry saved with another address,
 * or without the flag (an agent, or a client that doesn't know the field), finds no secret, so T3
 * can't be made to send it elsewhere or give it to an agent. Turning the flag on needs a new one.
 */
export const headerSecretKind = (transport: {
  readonly url: string;
  readonly callerIdentity?: boolean | undefined;
}): "header" | `caller-${string}` =>
  transport.callerIdentity === true
    ? `caller-${NodeCrypto.createHash("sha256").update(transport.url).digest("hex").slice(0, 32)}`
    : "header";

/**
 * Tools for a session the gateway doesn't serve. A server that asks for the caller is withheld:
 * reached directly, its headers would sit in the agent's config, where any thread could copy them.
 */
export const withoutCallerIdentityServers = (tools: McpProviderSessionTools) =>
  tools.servers.some(wantsCallerIdentity)
    ? agentTools(
        tools.servers.filter((server) => !wantsCallerIdentity(server)),
        tools.disabledSkills,
        tools.disabledAgentMcpServers,
      )
    : tools;
