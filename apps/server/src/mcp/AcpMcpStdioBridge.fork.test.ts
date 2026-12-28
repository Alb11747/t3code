// oxlint-disable-next-line effecttsgo/node-builtin-import -- In-memory CLI stdin.
import * as NodeStream from "node:stream";
import { expect, it, vi } from "vite-plus/test";
import { runAcpMcpCliFastPath } from "./AcpMcpStdioBridge.ts";
import { antigravityToolName } from "./antigravityAliases.fork.ts";

it("answers a superseded CLI list once without publishing its aliases in the new session", async () => {
  using _env = { [Symbol.dispose]: () => vi.unstubAllEnvs() };
  vi.stubEnv("T3_ACP_MCP_ENDPOINT", "http://127.0.0.1:1/mcp/up/connected_apps");
  vi.stubEnv("T3_ACP_MCP_AUTHORIZATION", "Bearer bridge-test");
  const input = new NodeStream.PassThrough();
  using _stdin = vi.spyOn(process, "stdin", "get").mockReturnValue(input as never);
  const send = (id: number, method: string, params = {}) =>
    input.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
  const pending = Promise.withResolvers<Response>();
  const page = (id: number, name: string) => ({
    jsonrpc: "2.0",
    id,
    result: { tools: [{ name }] },
  });
  using fetch = vi.spyOn(globalThis, "fetch").mockImplementation(async (_url, init) => {
    const { id } = JSON.parse(String(init?.body)) as { id: number };
    if (id === 2) {
      send(3, "initialize");
      return pending.promise;
    }
    if (id === 5) return Response.json(page(id, "new.tool"));
    return Response.json({ jsonrpc: "2.0", id, result: { protocolVersion: "2025-06-18" } });
  });
  const replies: unknown[] = [];
  using _stdout = vi.spyOn(process.stdout, "write").mockImplementation((line) => {
    const reply = JSON.parse(String(line)) as { id: number };
    replies.push(reply);
    switch (reply.id) {
      case 1:
        send(2, "tools/list");
        break;
      case 3: {
        const stale = page(2, "old.tool");
        pending.resolve(Response.json([stale, stale]));
        break;
      }
      case 2:
        send(4, "tools/call", { name: antigravityToolName("old.tool") });
        break;
      case 4:
        send(5, "tools/list");
        break;
      case 5:
        input.end();
        break;
    }
    return true;
  });
  send(1, "initialize");
  await runAcpMcpCliFastPath("acp-mcp-bridge", ["--antigravity-connected-apps"]);
  expect(replies).toMatchObject([
    { id: 1 },
    { id: 3 },
    { id: 2, error: { code: -32603 } },
    { id: 4, error: { code: -32602 } },
    page(5, antigravityToolName("new.tool")),
  ]);
  expect(fetch).toHaveBeenCalledTimes(4);
});
