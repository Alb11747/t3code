// Fork: who may change each server setting through `t3_settings_update`. A new key fails typecheck
// until classified: a fork setting is "agent" unless it allows spending. Upstream's credentials,
// commands, permissions, spending, deletion, hiding and remote access are the user's. Gap: a field
// added later inside an "agent" object or record becomes agent-editable without a decision here.
import {
  type AntigravitySettings,
  type ClaudeSettings,
  type CodexSettings,
  PROJECT_SCOPED_SERVER_SETTING_KEYS,
  type ProjectSettingsOverrides,
  type ServerSettings,
  type UsageLimitSourceConfig,
} from "@t3tools/contracts/settings";
import type {
  ProviderInstanceId,
  ProviderInstanceConfig,
} from "@t3tools/contracts/providerInstance";
import {
  MIN_COMPACTION_RULE_TOKENS,
  compactionRuleBelowMinimum,
  decodeCompactionRules,
} from "@t3tools/contracts/compactionLimits.fork";
import { containsSecretReference } from "@t3tools/contracts/settingsSecretValue";
import * as Result from "effect/Result";

import { SECRET_REDACTED } from "./settingsSecrets.ts";

/** `internal`: maintained by T3 itself. `theme`: written by `t3_theme_set`, which validates it. */
type Owner = "agent" | "user" | "internal" | "theme";
type Node =
  | Owner
  | { readonly agent: (value: unknown, current: unknown) => string | undefined }
  | {
      readonly fields: Readonly<Record<string, Node>>;
      /** Only the user removes the whole entry, even where agents may change every field. */
      readonly removal?: "user";
    }
  | { readonly each: (key: string, current: unknown) => Node };

type Exhaustive<T> = { readonly [K in keyof T]-?: Node };

const isRecord = (value: unknown): value is Readonly<Record<string, unknown>> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

// Settings skip a saved rule they cannot read, so a mistyped one is refused here instead.
const compactionRules: Node = {
  agent: (value, current) => {
    if (value === null) return undefined;
    const decoded = decodeCompactionRules(value);
    if (Result.isFailure(decoded))
      return `must be a list of {match, limits}: ${decoded.failure.message}`;
    // One converted from an older limit can be lower, and must not block a change beside it.
    const saved = Array.isArray(current) ? current : [];
    return decoded.success.some(
      (rule) => compactionRuleBelowMinimum(rule) && !saved.some((kept) => jsonEqual(kept, rule)),
    )
      ? `must keep autoCompact and provider "off" or at ${MIN_COMPACTION_RULE_TOKENS} tokens or more in a new or changed rule`
      : undefined;
  },
};

const CODEX: Exhaustive<CodexSettings> = {
  setupMode: "user",
  enabled: "user",
  binaryPath: "user",
  homePath: "user",
  shadowHomePath: "user",
  launchArgs: "user",
  customModels: "agent",
  // The composer prediction service spends no Codex usage, unlike the Labs suggestion.
  promptSuggestions: "agent",
  // Retired user preferences, still decoded from existing configs.
  idleCompactionEnabled: "user",
  idleCompactionMinutes: "user",
  idleCompactionMinTokens: "user",
};
const CLAUDE: Exhaustive<ClaudeSettings> = {
  enabled: "user",
  binaryPath: "user",
  homePath: "user",
  launchArgs: "user",
  customModels: "agent",
  autoCompactWindow: "agent",
  steerDelivery: "agent",
  questionMinWaitMinutes: "agent",
  questionMaxWaitMinutes: "agent",
  idleCompaction: "agent",
};
const ANTIGRAVITY: Exhaustive<AntigravitySettings> = {
  enabled: "user",
  authMethod: "user",
  apiKey: "user",
  gcpProject: "user",
  gcpLocation: "user",
  binaryPath: "user",
  customModels: "agent",
};
// Other drivers' configs are theirs to define; every field there stays the user's.
const DRIVER_CONFIGS: Readonly<Record<string, Readonly<Record<string, Node>>>> = {
  codex: CODEX,
  claudeAgent: CLAUDE,
  antigravity: ANTIGRAVITY,
};
/** Drivers with config an agent may edit. */
export const AGENT_EDITABLE_DRIVERS: ReadonlyArray<string> = Object.keys(DRIVER_CONFIGS);

/** Default instances that exist before settings.json has an entry for them; the id is the driver. */
export const DEFAULT_INSTANCE_DRIVERS: ReadonlySet<string> = new Set(["codex", "claudeAgent"]);

const providerInstance = (id: string, current: unknown): Node => {
  const driver = isRecord(current) ? current.driver : DEFAULT_INSTANCE_DRIVERS.has(id) ? id : null;
  // Adding a provider instance chooses what T3 runs and pays for.
  if (typeof driver !== "string") return "user";
  const config = DRIVER_CONFIGS[driver];
  const envelope: Exhaustive<ProviderInstanceConfig> = {
    driver: "user",
    displayName: "agent",
    accentColor: "agent",
    environment: "user",
    enabled: "user",
    usageAccess: "user",
    config: config === undefined ? "user" : { fields: config },
  };
  return { fields: envelope };
};

// Saving clears a kept key when `url` changes (`withoutRedirectedSecrets`), so an agent never sends
// a saved key to a new address.
const USAGE_LIMIT_SOURCE: Exhaustive<UsageLimitSourceConfig> = {
  kind: "agent",
  label: "agent",
  url: "agent",
  // Part of a reference would merge into a saved one and name any secret in the user's store. The
  // marker of a saved key would bring back one that a hand-deleted source of this id left behind.
  managementKey: {
    agent: (value) =>
      value === null || (typeof value === "string" && value.trim() !== SECRET_REDACTED)
        ? undefined
        : "must be the key itself; leave it out to keep the saved one",
  },
  enabled: "agent",
};

const MODEL_PREFERENCES: Exhaustive<
  NonNullable<ServerSettings["providerModelPreferences"]>[ProviderInstanceId]
> = {
  // Hides models from the user's picker.
  hiddenModels: "user",
  modelOrder: "agent",
};

const TOP_LEVEL: Exhaustive<ServerSettings> = {
  favorites: "agent",
  providerModelPreferences: {
    each: () => ({ fields: MODEL_PREFERENCES }),
  },
  // Deletes worktrees, here and in each project's overrides.
  worktreeCleanup: "user",
  // Every field decides when worktrees, browser artifacts or logs are deleted.
  storageCleanup: "user",
  // Deletes old tool calls from threads.
  deleteOldToolCalls: "user",
  // Without the copy, that deletion is for good.
  keepDeletedToolCalls: {
    agent: (value) =>
      value === true ? undefined : "can only be turned on by an agent; the user turns it off",
  },
  // Moves the boundary worktree cleanup deletes inside; the UI also records the old one.
  worktreesDirectory: "user",
  fastWorktreeCheckout: "agent",
  previousWorktreesDirectories: "internal",
  responseStreamingMode: "agent",
  // Whether agents may send feedback reports: the user's consent.
  agentFeedback: "user",
  // Silences provider update notices the user would see.
  enableProviderUpdateChecks: "user",
  autoUpdateProviders: "user",
  claudeIdleCloseMinutes: "agent",
  claudeIdleCloseMemoryThresholdPercent: "agent",
  continueThreadsAfterServerUpdate: "agent",
  keepAwakeWhileAgentsWork: "agent",
  requireConnectDeviceApproval: "user",
  enableAgentBrowserAccess: "user",
  enablePreviewTunnel: "user",
  cloudSpeechCredentials: "user",
  speechModelId: "agent",
  speechAcceleration: "agent",
  speechModelUnloadTimeout: "agent",
  speechProjectCustomWords: "agent",
  speechPostProcessingModelSelection: "agent",
  projectAgentBrowserAccessOverrides: "user",
  defaultAutoPull: "agent",
  defaultProjectScripts: "user",
  projectScriptOverrides: "user",
  projectAutoPullOverrides: "agent",
  defaultModelSelection: "agent",
  fallbackModelSelection: "agent",
  defaultRuntimeMode: "user",
  projectSettingsOverrides: { each: () => ({ fields: projectOverrides() }) },
  projectSettingsFolded: "internal",
  providerDisplayNamesMigrated: "internal",
  enableAgentDeviceAccess: "user",
  enableDeviceSupport: "user",
  deviceOnboardingCompleted: "internal",
  githubStarPromptDismissed: "internal",
  deviceHosts: "user",
  easDeviceHosts: "user",
  simlockDeviceHosts: "user",
  // Settling hides threads and starts the settled-worktree deletion clock.
  sidebarAutoSettleAfterDays: "user",
  compactIdleThreads: "agent",
  idleCompaction: "agent",
  idleCompactionWaiting: "agent",
  idleCompactionOpen: "agent",
  idleCompactionSettled: "agent",
  idleCompactionCosts: "agent",
  compactSnoozedThreads: "agent",
  // Fewer background fetches; a project still fetches once someone opens or uses it.
  autoPullWatchedOnly: "agent",
  snoozeLimitedThreads: "agent",
  // Spends quota on its own after a reset.
  autoResumeLimitedThreads: "user",
  codexPlanUsageOnly: "user",
  // Resuming starts held runs, which spend credits where a thread or setting allows them.
  codexPaused: "user",
  snoozePresets: "agent",
  // Hides threads from the user.
  hiddenThreadTags: "user",
  hideTaggedThreads: "user",
  guestSharingEnabled: "user",
  // On lets agents edit thread groups; off hides groups from the user.
  threadGroupsEnabled: "user",
  // Runs every workflow file in the T3 home.
  workflowsEnabled: "user",
  // Lowering it deletes run records.
  workflowSkippedRunsKept: "user",
  // A model call after every completed turn.
  promptSuggestionsEnabled: "user",
  // Spends quota on background compactions.
  backgroundCompactionEnabled: "user",
  // The user's own sign-in notices.
  dismissedMcpSignIns: "user",
  // Which MCP servers agents can reach.
  disabledAgentMcpServers: "user",
  // Starts these MCP server commands with every session.
  eagerMcpServers: "user",
  sidebarAutoSettleKeepPullRequests: "user",
  sidebarAutoSettleOnMerge: "user",
  backgroundActivity: "agent",
  automaticGitFetchInterval: "agent",
  providerHealthRefreshInterval: "agent",
  backgroundActivityProfile: "agent",
  defaultTheme: "theme",
  defaultThemeSetAt: "theme",
  defaultAppearance: "theme",
  defaultAppearanceSetAt: "theme",
  // Pushed to every client like the default theme, but t3_theme_set does not validate it.
  defaultSidebarRowLayout: "user",
  defaultSidebarRowLayoutSetAt: "user",
  environmentIcon: "agent",
  environmentName: "agent",
  defaultThreadEnvMode: "agent",
  newWorktreesStartFromOrigin: "agent",
  worktreeSubmodules: "agent",
  addProjectBaseDirectory: "agent",
  ghqCloneLayout: "agent",
  textGenerationModelSelection: "agent",
  threadTitleInstructions: "agent",
  promptCleanupModelSelection: "agent",
  promptCleanupInstructions: "agent",
  promptWritingInstructions: "agent",
  promptCleanupUsesChat: "agent",
  promptCleanupProtectsCode: "agent",
  promptSuggestionModelSelection: "agent",
  branchNamingMode: "agent",
  branchNamePrefix: "agent",
  branchNameInstructions: "agent",
  removeAgentCreditsOnMerge: "agent",
  sourceControlWritingStyle: "agent",
  sourceControlWriterModelSelection: "agent",
  reviewGuidesEnabled: "agent",
  reviewGuideModelSelection: "agent",
  reviewGuideInstructions: "agent",
  pullRequestMergeMethod: "agent",
  providerInstances: { each: providerInstance },
  // OTLP endpoints receive telemetry, and their URLs can carry credentials.
  observability: "user",
  // The user's consent. Only server.setTelemetryTier checks its locks.
  telemetryTier: "user",
  telemetryTierUpdatedAt: "user",
  sourceControlHosts: "user",
  offeredSourceControlProviders: "agent",
  // Removing a source would also delete its saved key.
  usageLimitSources: { each: () => ({ fields: USAGE_LIMIT_SOURCE, removal: "user" }) },
  agentsCanRedeemResetCredits: "user",
  agentsCanAllowCodexCredits: "user",
  // Runs this file on the server, which only a full-access caller of the tool can change.
  agentWorkHook: "agent",
  codexCreditBlockDisabled: "user",
  // An API key and the URL it is sent to.
  textGenerators: "user",
  secretProviders: "user",
  // Lowering it deletes usage history.
  usageHistoryRetentionDays: "user",
  usagePriceOverrides: "agent",
  // Each delivery still checks the thread it resolves to against its sender's or task's limits.
  threadAliases: "agent",
  usageModelAliases: "agent",
  usageModelFilter: "agent",
  mcpServers: "user",
  // Standing approvals for T3 MCP tool calls: granting them widens agent access.
  codexMcpToolApprovals: "user",
  // Re-enabling a skill undoes the user's choice; projects inherit this owner.
  disabledSkills: "user",
  // When timed FYIs (failure, hold and usage notices) wake an owner; questions stay immediate.
  fyiFlushDelays: "agent",
  compactionRules,
};

// A project's override of a key belongs to whoever owns the key itself.
function projectOverrides(): Exhaustive<ProjectSettingsOverrides> {
  const shared = Object.fromEntries(
    PROJECT_SCOPED_SERVER_SETTING_KEYS.map((key) => [key, TOP_LEVEL[key]]),
  ) as Record<(typeof PROJECT_SCOPED_SERVER_SETTING_KEYS)[number], Node>;
  return {
    ...shared,
    providerInstances: { each: () => ({ fields: { enabled: "user" } }) },
  };
}

const ROOT: Node = { fields: TOP_LEVEL };

export interface AgentSettingsDenial {
  readonly path: ReadonlyArray<string>;
  /** `unmigrated`: a client-held list that has not migrated to the server yet. */
  readonly owner: Exclude<Owner, "agent"> | "unmigrated";
}
export interface AgentSettingsCheck {
  readonly denied: ReadonlyArray<AgentSettingsDenial>;
  readonly invalid: ReadonlyArray<{
    readonly path: ReadonlyArray<string>;
    readonly reason: string;
  }>;
}

const UNMIGRATED_CLIENT_LISTS = ["favorites", "providerModelPreferences"] as const;

const jsonEqual = (left: unknown, right: unknown): boolean =>
  JSON.stringify(left) === JSON.stringify(right);

/** Whether removing `current` from under `node` would remove only what agents may change. */
function onlyAgentOwned(node: Node, current: unknown): boolean {
  if (current === undefined) return true;
  if (typeof node === "string") return node === "agent";
  if ("agent" in node) return true;
  if (!isRecord(current)) return false;
  if ("fields" in node) {
    if (node.removal === "user") return false;
    return Object.entries(current).every(([key, value]) => {
      const field = Object.hasOwn(node.fields, key) ? node.fields[key] : undefined;
      return field !== undefined && onlyAgentOwned(field, value);
    });
  }
  return Object.entries(current).every(([key, value]) =>
    onlyAgentOwned(node.each(key, value), value),
  );
}

/**
 * Checks a JSON merge patch (RFC 7396) over the encoded settings. Replacing or deleting a parent
 * is allowed only when everything it holds now is agent-owned, so no user-only value can be
 * dropped or overwritten through its parent. Resending a value unchanged is allowed.
 */
export function checkAgentSettingsPatch(current: unknown, patch: unknown): AgentSettingsCheck {
  const denied: Array<AgentSettingsDenial> = [];
  const invalid: Array<{ path: ReadonlyArray<string>; reason: string }> = [];
  const forbidden = forbiddenKeyPath(patch, []);
  if (forbidden !== undefined) {
    invalid.push({ path: forbidden, reason: "is not allowed" });
    return { denied, invalid };
  }
  // Null means clients still hold these lists and copy them in once while it stays null. Writing
  // over null skips that copy; resetting to null makes clients copy stale lists back in.
  for (const key of UNMIGRATED_CLIENT_LISTS) {
    const value = isRecord(patch) ? patch[key] : undefined;
    const stored = isRecord(current) ? current[key] : undefined;
    if (value !== undefined && (value === null) !== (stored === null)) {
      denied.push({ path: [key], owner: stored === null ? "unmigrated" : "user" });
    }
  }
  if (denied.length > 0) return { denied, invalid };
  if (containsSecretReference(patch)) {
    denied.push({ path: [], owner: "user" });
    return { denied, invalid };
  }
  const visit = (
    node: Node,
    currentValue: unknown,
    value: unknown,
    path: ReadonlyArray<string>,
  ) => {
    // Unchanged only if merging leaves the stored value as it is; `null` deletes even a stored null.
    const unchanged =
      value === null
        ? currentValue === undefined
        : jsonEqual(currentValue, applyMergePatch(currentValue, value));
    if (unchanged) return;
    if (typeof node === "string") {
      if (node !== "agent") denied.push({ path, owner: node });
      return;
    }
    if ("agent" in node) {
      const reason = node.agent(value, currentValue);
      if (reason !== undefined) invalid.push({ path, reason });
      return;
    }
    if (!isRecord(value)) {
      // A replacement or deletion: everything it holds now must be the agent's to drop.
      if (!onlyAgentOwned(node, currentValue)) denied.push({ path, owner: "user" });
      return;
    }
    const currentRecord = isRecord(currentValue) ? currentValue : {};
    for (const [key, child] of Object.entries(value)) {
      const childCurrent = Object.hasOwn(currentRecord, key) ? currentRecord[key] : undefined;
      if ("fields" in node) {
        const field = Object.hasOwn(node.fields, key) ? node.fields[key] : undefined;
        // Unknown keys would survive decoding in configs T3 keeps verbatim.
        if (field === undefined) invalid.push({ path: [...path, key], reason: "is not a setting" });
        else visit(field, childCurrent, child, [...path, key]);
      } else {
        visit(node.each(key, childCurrent), childCurrent, child, [...path, key]);
      }
    }
  };
  if (!isRecord(patch)) {
    invalid.push({ path: [], reason: "must be an object" });
  } else {
    visit(ROOT, current, patch, []);
  }
  return { denied, invalid };
}

// JSON.parse makes `__proto__` an own key; assigning it would replace a prototype instead.
const FORBIDDEN_KEYS: ReadonlySet<string> = new Set(["__proto__", "constructor", "prototype"]);

/** The first path in `value`, at any depth, through a key that could reach a prototype. */
function forbiddenKeyPath(
  value: unknown,
  path: ReadonlyArray<string>,
): ReadonlyArray<string> | undefined {
  // JSON.parse reads `1e400` as Infinity, which JSON writes back as null.
  if (typeof value === "number" && !Number.isFinite(value)) return path;
  if (value === null || typeof value !== "object") return undefined;
  for (const [key, child] of Object.entries(value)) {
    if (FORBIDDEN_KEYS.has(key)) return [...path, key];
    const found = forbiddenKeyPath(child, [...path, key]);
    if (found !== undefined) return found;
  }
  return undefined;
}

/** RFC 7396: objects merge, `null` deletes, anything else replaces. Prototype keys are skipped. */
export function applyMergePatch(target: unknown, patch: unknown): unknown {
  if (!isRecord(patch)) return patch;
  const result: Record<string, unknown> = isRecord(target) ? { ...target } : {};
  for (const [key, value] of Object.entries(patch)) {
    if (FORBIDDEN_KEYS.has(key)) continue;
    if (value === null) delete result[key];
    else result[key] = applyMergePatch(result[key], value);
  }
  return result;
}
