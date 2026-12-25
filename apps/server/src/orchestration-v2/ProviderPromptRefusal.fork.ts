import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

/** The query exited before the turn attached, so the prompt was never offered. */
const CLAUDE_QUERY_ENDED_BEFORE_TURN_DETAIL =
  "Claude provider query ended before the turn could start.";

const isProviderAdapterProtocolError = Schema.is(ProviderAdapter.ProviderAdapterProtocolError);
const isProviderAdapterTurnStartError = Schema.is(ProviderAdapter.ProviderAdapterTurnStartError);

/**
 * Claude refuses these before it reads the prompt: replacing a process running background work,
 * launch arguments whose appended system prompt or settings cannot be read, or MCP registration
 * that never answers while the query opens. A query that ends before the turn attaches (such as a
 * rejected resume point) never received the prompt either.
 */
const PROMPT_REFUSAL_TAGS = [
  "ClaudeBackgroundWorkBlocksQueryReplacementError",
  "ClaudeAppendSystemPromptFileError",
  "ClaudeAppendSystemPromptMissingValueError",
  "ClaudeSettingsLaunchArgError",
  "ClaudeMcpRegistrationTimeoutError",
] as const;

/** The usage limit a provider refused this start with, if it did so before accepting the prompt. */
export const refusedUsageLimit = (
  error: unknown,
): ProviderAdapter.ProviderAdapterProtocolError["usageLimit"] =>
  isProviderAdapterProtocolError(error)
    ? error.usageLimit
    : Predicate.hasProperty(error, "cause")
      ? refusedUsageLimit(error.cause)
      : undefined;

export const refusedBeforePrompt = (error: unknown): boolean =>
  PROMPT_REFUSAL_TAGS.some((tag) => Predicate.isTagged(error, tag)) ||
  refusedUsageLimit(error) !== undefined ||
  (isProviderAdapterTurnStartError(error) && error.refusedBeforePrompt === true) ||
  (isProviderAdapterProtocolError(error) &&
    ((error.driver === "claudeAgent" && error.detail === CLAUDE_QUERY_ENDED_BEFORE_TURN_DETAIL) ||
      (error.driver === "codex" &&
        (error.reason === "provider_start_busy" || error.reason === "codex_submission_held")))) ||
  (Predicate.hasProperty(error, "cause") && refusedBeforePrompt(error.cause));
