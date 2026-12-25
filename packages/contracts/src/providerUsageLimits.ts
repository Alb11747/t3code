import * as Schema from "effect/Schema";

import {
  ForwardCompatibleArray,
  IsoDateTime,
  NonNegativeInt,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";
import { UsageLimitSourceId } from "./usageLimitSourceId.ts";

export const CodexAdmissionContext = Schema.Struct({
  instanceId: ProviderInstanceId,
  model: TrimmedNonEmptyString,
  funding: Schema.Literals(["plan-only", "credit-enabled"]),
  route: Schema.Literals(["native", "hub"]),
  generation: TrimmedNonEmptyString,
  credentialEpoch: Schema.optional(TrimmedNonEmptyString),
  loginFingerprint: Schema.optional(TrimmedNonEmptyString),
  sourceId: Schema.optional(UsageLimitSourceId),
  pin: Schema.optional(TrimmedNonEmptyString),
  /** Opaque hash of a hub source's endpoint, management credentials and unfiltered pool. */
  sourceIdentity: Schema.optional(TrimmedNonEmptyString),
  session: Schema.optional(TrimmedNonEmptyString),
  retry: Schema.optional(Schema.Literal(true)),
  grant: Schema.optional(Schema.Literal(true)),
  defaultProtection: Schema.optional(Schema.Boolean),
});
export type CodexAdmissionContext = typeof CodexAdmissionContext.Type;

/** Same dispatch route, ignoring which credential generation produced the evidence. */
export function sameCodexAdmissionRoute(a: CodexAdmissionContext, b: CodexAdmissionContext) {
  return (
    a.instanceId === b.instanceId &&
    a.model === b.model &&
    a.funding === b.funding &&
    a.route === b.route &&
    a.sourceId === b.sourceId &&
    a.pin === b.pin &&
    a.session === b.session &&
    a.retry === b.retry &&
    a.grant === b.grant &&
    a.defaultProtection === b.defaultProtection
  );
}

export function sameCodexAdmissionContext(a: CodexAdmissionContext, b: CodexAdmissionContext) {
  return (
    sameCodexAdmissionRoute(a, b) &&
    a.generation === b.generation &&
    a.credentialEpoch === b.credentialEpoch &&
    a.loginFingerprint === b.loginFingerprint &&
    a.sourceIdentity === b.sourceIdentity
  );
}

/** Stable per-provider ids let sparse updates merge with full probes. */
export const ServerProviderUsageWindow = Schema.Struct({
  id: TrimmedNonEmptyString,
  kind: Schema.Literals(["session", "weekly", "monthly", "other"]),
  label: TrimmedNonEmptyString,
  /** When present, this limit applies only to these provider model IDs. */
  modelIds: Schema.optional(Schema.Array(TrimmedNonEmptyString)),
  providerIds: Schema.optional(Schema.Array(TrimmedNonEmptyString)),
  usedPercent: Schema.Number.check(Schema.isBetween({ minimum: 0, maximum: 100 })),
  resetsAt: Schema.optional(IsoDateTime),
  /** The account keeps working past this limit, at extra cost. */
  overageAllowed: Schema.optional(Schema.Boolean),
  windowDurationMins: Schema.optional(NonNegativeInt),
});
export type ServerProviderUsageWindow = typeof ServerProviderUsageWindow.Type;

/** Claude's model-specific weekly limits gate that model. Monthly spend gates paid extra usage. */
export function claudeWindowApplies(window: ServerProviderUsageWindow, model: string): boolean {
  if (window.id === "monthly_spend") return false;
  const prefix = "seven_day_";
  if (!window.id.startsWith(prefix)) return true;
  return model
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .includes(window.id.slice(prefix.length));
}

/** One kind of banked reset, such as Claude's weekly reset or its Fable-only reset. */
export const ServerProviderResetCreditOption = Schema.Struct({
  creditId: TrimmedNonEmptyString,
  label: TrimmedNonEmptyString,
  description: TrimmedNonEmptyString,
  availableCount: NonNegativeInt,
  expiresAt: Schema.optional(IsoDateTime),
});
export type ServerProviderResetCreditOption = typeof ServerProviderResetCreditOption.Type;

export const ServerProviderResetCredits = Schema.Struct({
  availableCount: NonNegativeInt,
  nextExpiresAt: Schema.optional(IsoDateTime),
  /** Pins hub redemption to the displayed credit, including retries from another client. */
  nextCreditId: Schema.optional(TrimmedNonEmptyString),
  /** Present when resets differ in what they refill; redeem one by its `creditId`. */
  options: Schema.optional(ForwardCompatibleArray(ServerProviderResetCreditOption)),
});
export type ServerProviderResetCredits = typeof ServerProviderResetCredits.Type;

/** Fork: Codex pay-as-you-go credits that keep a plan working past its usage limits. */
export const ServerProviderUsageCredits = Schema.Struct({
  hasCredits: Schema.Boolean,
  unlimited: Schema.Boolean,
  /** Remaining credits, absent when the provider reports no number. */
  balance: Schema.optional(Schema.Number.check(Schema.isFinite())),
});
export type ServerProviderUsageCredits = typeof ServerProviderUsageCredits.Type;

/** Clear bars for unavailable accounts; retain last good bars after a failed probe. */
export const ServerProviderUsageLimits = Schema.Struct({
  checkedAt: IsoDateTime,
  windows: ForwardCompatibleArray(ServerProviderUsageWindow),
  /** A $0 monthly spend cap has no percentage, so it cannot be a window. */
  zeroSpendCap: Schema.optional(Schema.Boolean),
  credentialFingerprint: Schema.optional(TrimmedNonEmptyString),
  resetCredits: Schema.optional(ServerProviderResetCredits),
  usageCredits: Schema.optional(ServerProviderUsageCredits),
  spendControlReached: Schema.optional(Schema.Boolean),
  planType: Schema.optional(TrimmedNonEmptyString),
  rateLimitReached: Schema.optional(Schema.Literal(true)),
  externalUsage: Schema.optional(
    Schema.Struct({
      label: TrimmedNonEmptyString,
      url: TrimmedNonEmptyString,
    }),
  ),
  /** Limits need T3 to read the provider's sign-in, and the user has not allowed usage access yet. */
  needsUsageAccess: Schema.optional(Schema.Literal(true)),
  unavailable: Schema.optional(
    Schema.Struct({
      reason: Schema.Literals(["unsupported", "probeFailed"]),
      message: Schema.optional(TrimmedNonEmptyString),
    }),
  ),
});
export type ServerProviderUsageLimits = typeof ServerProviderUsageLimits.Type;

/** Partial updates merge windows by id; omitted windows remain unchanged. */
export const ProviderUsageLimitsUpdate = Schema.Struct({
  windows: Schema.Array(ServerProviderUsageWindow),
  planType: Schema.optional(TrimmedNonEmptyString),
  rateLimitReached: Schema.optional(Schema.Boolean),
});
export type ProviderUsageLimitsUpdate = typeof ProviderUsageLimitsUpdate.Type;

/** Fork: a CLIProxyAPI quota router's name for one account, as AgentBridge also derives it. */
export const RouterAccountAlias = TrimmedNonEmptyString.check(
  Schema.isPattern(/^account-[0-9a-f]{16}$/),
);
export type RouterAccountAlias = typeof RouterAccountAlias.Type;

export const UsageLimitSourceAccount = Schema.Struct({
  id: TrimmedNonEmptyString,
  /** Fork: the quota router's alias for this account, which its pins name. */
  routerAlias: Schema.optional(RouterAccountAlias),
  driver: ProviderDriverKind,
  email: Schema.optional(TrimmedNonEmptyString),
  plan: Schema.optional(TrimmedNonEmptyString),
  /** When a separate account profile last identified the plan. */
  planObservedAt: Schema.optional(IsoDateTime),
  subscriptionEndsAt: Schema.optional(IsoDateTime),
  /**
   * Fork: the subscription ended and the provider refuses its usage reads, so limit displays leave
   * the account out. It stays listed because existing pins still name it.
   */
  subscriptionLapsed: Schema.optional(Schema.Literal(true)),
  workspaceId: Schema.optional(TrimmedNonEmptyString),
  /** The models the hub routes to this account. */
  models: Schema.optional(Schema.Array(TrimmedNonEmptyString)),
  usageLimits: ServerProviderUsageLimits,
});
export type UsageLimitSourceAccount = typeof UsageLimitSourceAccount.Type;

export const HttpQuotaAccount = Schema.Struct({
  id: TrimmedNonEmptyString,
  label: TrimmedNonEmptyString,
  providerInstanceId: Schema.optional(ProviderInstanceId),
  /** Fork: when the source last read this account, so a stale reading shows its age. */
  readAt: Schema.optional(IsoDateTime),
  refreshable: Schema.optional(Schema.Boolean),
  refreshAfter: Schema.optional(IsoDateTime),
  windows: Schema.Array(
    Schema.Struct({
      id: ServerProviderUsageWindow.fields.id,
      kind: ServerProviderUsageWindow.fields.kind,
      label: ServerProviderUsageWindow.fields.label,
      usedPercent: ServerProviderUsageWindow.fields.usedPercent,
      resetsAt: ServerProviderUsageWindow.fields.resetsAt,
    }),
  ),
});

export const HttpQuotaRefreshInput = Schema.Struct({
  sourceId: UsageLimitSourceId,
  accountId: TrimmedNonEmptyString,
});
export type HttpQuotaRefreshInput = typeof HttpQuotaRefreshInput.Type;

export const HttpQuotaRefreshResult = Schema.Struct({
  outcome: Schema.Literals(["refreshed", "busy", "rate-limited"]),
  retryAt: Schema.optional(IsoDateTime),
});

export const HttpQuotaResponse = Schema.Struct({
  version: Schema.Literal(1),
  accounts: Schema.Array(HttpQuotaAccount),
});

export const CodexExpectedReset = Schema.Struct({
  account: Schema.optional(TrimmedNonEmptyString),
  window: Schema.Literals(["5h", "7d"]),
  expected_at: IsoDateTime,
  date: Schema.optional(TrimmedNonEmptyString),
  timezone: Schema.optional(TrimmedNonEmptyString),
  source: TrimmedNonEmptyString,
});
export const CodexPrimedReset = Schema.Struct({
  account: RouterAccountAlias,
  claims_remaining: NonNegativeInt,
  expires_at: IsoDateTime,
  source: TrimmedNonEmptyString,
});
export type CodexPrimedReset = typeof CodexPrimedReset.Type;

export const CodexCreditPolicy = Schema.Struct({
  enabled: Schema.Boolean,
  expected_resets: Schema.Array(CodexExpectedReset),
  revision: TrimmedNonEmptyString,
  primed_resets: Schema.optional(Schema.Array(CodexPrimedReset)),
});
export type CodexCreditPolicy = typeof CodexCreditPolicy.Type;
export const CodexCreditProtectionInput = Schema.Struct({
  sourceId: UsageLimitSourceId,
  enabled: Schema.Boolean,
});

export const UsageLimitSourceSnapshot = Schema.Struct({
  id: UsageLimitSourceId,
  kind: Schema.Literals(["cliproxy", "http"]),
  label: TrimmedNonEmptyString,
  /** Origin of the hub, which also serves the agents sent through it. */
  origin: Schema.optional(TrimmedNonEmptyString),
  /** Origin and base path of the hub, which tell apart hubs served from one origin. */
  endpoint: Schema.optional(TrimmedNonEmptyString),
  checkedAt: IsoDateTime,
  accounts: ForwardCompatibleArray(UsageLimitSourceAccount),
  codexCreditPolicy: Schema.optional(CodexCreditPolicy),
  quotaAccounts: Schema.optional(ForwardCompatibleArray(HttpQuotaAccount)),
  /** Hub provider names of enabled accounts that T3 Code cannot read. */
  unreadProviders: Schema.optional(Schema.Array(TrimmedNonEmptyString)),
  error: Schema.optional(TrimmedNonEmptyString),
  /** Fork: the hub's `oauth-model-alias`, by router channel (`claude`, `codex`): retired ID -> model. */
  modelAliases: Schema.optional(
    Schema.Record(Schema.String, Schema.Record(Schema.String, TrimmedNonEmptyString)),
  ),
});
export type UsageLimitSourceSnapshot = typeof UsageLimitSourceSnapshot.Type;

export const UsageLimitSourceSnapshots = ForwardCompatibleArray(UsageLimitSourceSnapshot);
export type UsageLimitSourceSnapshots = typeof UsageLimitSourceSnapshots.Type;

export const UsageLimitSourceConsumeResetCreditInput = Schema.Struct({
  sourceId: UsageLimitSourceId,
  accountId: TrimmedNonEmptyString,
  creditId: TrimmedNonEmptyString,
});
export type UsageLimitSourceConsumeResetCreditInput =
  typeof UsageLimitSourceConsumeResetCreditInput.Type;

export const ProviderConsumeResetCreditInput = Schema.Union([
  Schema.Struct({
    instanceId: ProviderInstanceId,
    creditId: Schema.optional(TrimmedNonEmptyString),
  }),
  UsageLimitSourceConsumeResetCreditInput,
]);
export type ProviderConsumeResetCreditInput = typeof ProviderConsumeResetCreditInput.Type;

export class UsageLimitSourceError extends Schema.TaggedError<UsageLimitSourceError>()(
  "UsageLimitSourceError",
  {
    detail: Schema.String,
    /** Fork: the HTTP status when the provider, not the hub, refused the request. */
    providerStatus: Schema.optional(Schema.Number),
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export const ProviderConsumeResetCreditOutcome = Schema.Literals([
  "reset",
  "nothingToReset",
  "noCredit",
  "alreadyRedeemed",
]);
export type ProviderConsumeResetCreditOutcome = typeof ProviderConsumeResetCreditOutcome.Type;

export const ProviderConsumeResetCreditResult = Schema.Struct({
  outcome: ProviderConsumeResetCreditOutcome,
  warning: Schema.optional(TrimmedNonEmptyString),
});
export type ProviderConsumeResetCreditResult = typeof ProviderConsumeResetCreditResult.Type;

export const UsageLimitsReport = Schema.Struct({
  createdAt: IsoDateTime,
  accounts: Schema.Array(
    Schema.Struct({
      id: TrimmedNonEmptyString,
      driver: ProviderDriverKind,
      label: TrimmedNonEmptyString,
      plan: Schema.optional(TrimmedNonEmptyString),
      email: Schema.optional(TrimmedNonEmptyString),
      sourceLabel: Schema.optional(TrimmedNonEmptyString),
      instanceId: Schema.optional(ProviderInstanceId),
      resetCreditInput: Schema.optional(ProviderConsumeResetCreditInput),
      displayName: Schema.optional(Schema.String),
      accentColor: Schema.optional(Schema.String),
      limits: ServerProviderUsageLimits,
    }),
  ),
  notices: Schema.Array(Schema.String),
});
export type UsageLimitsReport = typeof UsageLimitsReport.Type;
