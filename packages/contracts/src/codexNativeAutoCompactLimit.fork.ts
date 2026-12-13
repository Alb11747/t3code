import * as Schema from "effect/Schema";

/**
 * Fork: a thread's Codex `model_auto_compact_token_limit`. Codex reads it as a TOML integer, so it
 * stays a safe one; Codex caps it at its own share of the model's window.
 */
export const CodexNativeAutoCompactLimit = Schema.Int.check(
  Schema.isGreaterThanOrEqualTo(1),
  Schema.isLessThanOrEqualTo(Number.MAX_SAFE_INTEGER),
);
export type CodexNativeAutoCompactLimit = typeof CodexNativeAutoCompactLimit.Type;
