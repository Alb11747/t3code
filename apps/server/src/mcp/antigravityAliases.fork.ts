// oxlint-disable-next-line effecttsgo/node-builtin-import -- Synchronous name mapping in the stdio relay.
import * as NodeCrypto from "node:crypto";
import * as NodeUtil from "node:util";
import * as Predicate from "effect/Predicate";

// Antigravity adds "mcp_connected_apps_" before applying the 64-character limit.
// Reserve the suffix even for legal names so a later page cannot shadow an alias.
const ordinary = (name: string) =>
  /^[A-Za-z0-9_-]{1,45}$/.test(name) && !/__[a-f0-9]{12}$/i.test(name);

export function antigravityToolName(name: string) {
  return (
    name.replace(/[^A-Za-z0-9_-]/gu, "_").slice(0, 31) +
    "__" +
    NodeCrypto.createHash("sha256").update(name).digest("hex").slice(0, 12)
  );
}

export function antigravityAliases(aliasFor = antigravityToolName) {
  const originals = new Map<string, string>();
  return {
    resolve(name: unknown) {
      if (typeof name !== "string") return undefined;
      return ordinary(name) ? name : originals.get(name);
    },
    // Antigravity reads content even when the upstream puts the data only in structuredContent.
    call(result: unknown) {
      if (
        !Predicate.isObject(result) ||
        result.isError ||
        !Predicate.isObject(result.structuredContent) ||
        !Array.isArray(result.content)
      ) {
        return result;
      }
      const { content, structuredContent } = result;
      const text = JSON.stringify(structuredContent);
      for (const block of content) {
        if (block?.type !== "text" || typeof block.text !== "string") continue;
        if (block.text.includes(text)) return result;
        try {
          if (NodeUtil.isDeepStrictEqual(JSON.parse(block.text), structuredContent)) return result;
        } catch {
          // Ordinary confirmation text is not JSON.
        }
      }
      return { ...result, content: [...content, { type: "text", text }] };
    },
    list(result: unknown) {
      if (!Predicate.isObject(result) || !Array.isArray(result.tools)) return result;
      const tools: unknown[] = [];
      for (const tool of result.tools) {
        if (!Predicate.isObject(tool) || typeof tool.name !== "string" || !tool.name) continue;
        const name = tool.name;
        if (ordinary(name)) {
          tools.push(tool);
          continue;
        }
        const alias = aliasFor(name);
        const previous = originals.get(alias);
        if (previous !== undefined && previous !== name) {
          // stdout is the protocol channel. Do not print the upstream name or arguments.
          process.stderr.write("Skipped a colliding Antigravity MCP tool alias.\n");
          continue;
        }
        originals.set(alias, name);
        tools.push({ ...tool, name: alias });
      }
      return { ...result, tools };
    },
  };
}
