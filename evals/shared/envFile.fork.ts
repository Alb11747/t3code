// Preloaded by the eval scripts in place of `node --env-file`, which never overrides a
// variable that is already set, even to "". Agent shells routed through a gateway export
// ANTHROPIC_API_KEY="" on purpose so a stray key cannot bypass the gateway, which left every
// eval without its key. Here an empty variable counts as unset; non-empty ones still win.
// oxlint-disable effecttsgo/node-builtin-import -- A node --import preload runs before any Effect runtime.
import * as NodeFS from "node:fs";
import * as NodeUtil from "node:util";

const envFile = new URL("../../.env", import.meta.url);

if (NodeFS.existsSync(envFile)) {
  for (const [name, value] of Object.entries(
    NodeUtil.parseEnv(NodeFS.readFileSync(envFile, "utf8")),
  )) {
    if (!process.env[name]) process.env[name] = value;
  }
}
