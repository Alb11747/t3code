// Fork: config keys the server reads from current settings, so changing one must not rebuild the
// instance and interrupt its turns. List only keys no code reads from the build-time config, or the
// change is silently ignored. Readers: CodexComposerPredictions, Orchestrator steer delivery,
// `resolveIdleCompaction` and the adapters' `liveInstanceSettings`.
const LIVE_PROVIDER_CONFIG_KEYS: Readonly<Record<string, ReadonlyArray<string>>> = {
  codex: ["promptSuggestions", "autoCompactLimits"],
  claudeAgent: [
    "steerDelivery",
    "idleCompaction",
    "autoCompactLimits",
    "questionMinWaitMinutes",
    "questionMaxWaitMinutes",
    // Read at each process launch; a running process keeps the window it started with.
    "autoCompactWindow",
  ],
};

interface ProviderInstanceLike {
  readonly driver: string;
  readonly config?: unknown;
}

/** The instance without the config keys its driver reads live, for the rebuild comparison. */
export function withoutLiveProviderConfig<Instance extends ProviderInstanceLike>(
  instance: Instance,
): Instance {
  const live = Object.hasOwn(LIVE_PROVIDER_CONFIG_KEYS, instance.driver)
    ? LIVE_PROVIDER_CONFIG_KEYS[instance.driver]
    : undefined;
  const config = instance.config;
  if (live === undefined || typeof config !== "object" || config === null) return instance;
  if (!live.some((key) => key in config)) return instance;
  const rest: Record<string, unknown> = { ...config };
  for (const key of live) delete rest[key];
  // A default instance built without a config compares equal to one holding only live keys.
  if (Object.keys(rest).length > 0) return { ...instance, config: rest };
  const { config: _empty, ...withoutConfig } = instance;
  return withoutConfig as Instance;
}
