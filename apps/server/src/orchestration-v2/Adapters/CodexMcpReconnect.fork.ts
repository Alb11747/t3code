import type * as CodexClient from "effect-codex-app-server/client";
import type * as CodexSchema from "effect-codex-app-server/schema";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";

// Reload reconciles every loaded thread in this app-server. Never replay a call
// whose side effects may have happened before the transport closed.
export function makeMcpReconnect(
  client: Pick<CodexClient.CodexAppServerClient["Service"], "request">,
  scope: Scope.Scope,
) {
  let reloading = false;
  let nextReloadAt = 0;
  return Effect.fnUntraced(function* (item: CodexSchema.V2ThreadItem) {
    if (item.type !== "mcpToolCall" || !item.error?.message.includes("Transport closed")) return;
    const now = yield* Clock.currentTimeMillis;
    if (reloading || now < nextReloadAt) return;
    reloading = true;
    nextReloadAt = now + 30_000;
    yield* client.request("config/mcpServer/reload", undefined).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Codex MCP reload failed", { server: item.server, cause }),
      ),
      Effect.ensuring(
        Effect.sync(() => {
          reloading = false;
        }),
      ),
      Effect.forkIn(scope, { startImmediately: true }),
    );
  });
}
