import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

/**
 * Fork: Codex next-prompt prediction through ChatGPT's composer prediction service, which does
 * not spend Codex usage. The key matches the fork's October setting so stored values carry over.
 * Upstream's Labs `promptSuggestionsEnabled` samples with `thread/sample` instead; when both are
 * on, Codex uses only this path.
 */
export const CodexPromptPredictionSetting = Schema.Boolean.pipe(
  Schema.withDecodingDefault(Effect.succeed(false)),
  Schema.annotateKey({
    title: "Free next-prompt prediction",
    description:
      "After a turn started by your own prompt, predict your next prompt with ChatGPT's composer prediction service and show it in the empty composer (Tab or Right Arrow to use it). Doesn't use Codex usage. Needs ChatGPT sign-in. Skips agent messages, scheduled tasks and delegated threads. Replaces the Labs prompt suggestions for Codex while on.",
    providerSettingsForm: { control: "switch" },
  }),
);

interface ProviderInstanceLike {
  readonly driver: string;
  readonly enabled?: boolean | undefined;
  readonly config?: unknown;
}

/** The instance's stored fork setting, or undefined when it has none. */
export function codexInstancePromptPrediction(instance: ProviderInstanceLike): boolean | undefined {
  if (instance.driver !== "codex") return undefined;
  const config = instance.config;
  return typeof config === "object" &&
    config !== null &&
    "promptSuggestions" in config &&
    typeof config.promptSuggestions === "boolean"
    ? config.promptSuggestions
    : undefined;
}

/** Whether any enabled Codex instance turns the fork's free prediction on. */
export function codexPromptPredictionEnabled(settings: {
  readonly providerInstances: Readonly<Record<string, ProviderInstanceLike>>;
}): boolean {
  return Object.values(settings.providerInstances).some(
    (instance) => instance.enabled !== false && codexInstancePromptPrediction(instance) === true,
  );
}

/**
 * The instance config without the keys Codex reads live, so changing them does not rebuild the
 * instance and interrupt its running turns.
 */
export function withoutLiveCodexConfig<Instance extends ProviderInstanceLike>(
  instance: Instance,
): Instance {
  if (codexInstancePromptPrediction(instance) === undefined) return instance;
  const { promptSuggestions: _live, ...config } = instance.config as Record<string, unknown>;
  // A default instance built without a config compares equal to one holding only the switch.
  if (Object.keys(config).length > 0) return { ...instance, config };
  const { config: _empty, ...rest } = instance;
  return rest as Instance;
}
