import {
  CodexCreditPolicy,
  IsoDateTime,
  ProviderDriverKind,
  UsageLimitSourceError,
  type ClaudeKeepWarmHold,
  type RouterHoldCache,
  type PacedWindow,
  type ProviderConsumeResetCreditResult,
  type ServerProviderUsageWindow,
  type UsageLimitSourceAccount,
  type UsageLimitSourceConfig,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Digest from "effect/crypto/Digest";
import * as Mac from "effect/crypto/Mac";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Hex from "effect/encoding/Hex";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { HttpClient, HttpClientError, HttpClientRequest, HttpClientResponse } from "effect/http";

import { codexPlanLabel } from "../provider/CodexProvider.ts";
import {
  PACED_PATH,
  pacedBody,
  RouterAccountPace,
  RouterPacedSessions,
  unpacedBody,
} from "./pacedSessions.fork.ts";
import { codexRateLimitsToLimits } from "../provider/codexUsageLimits.ts";
import { claudeUsageResponseToLimits } from "../provider/claudeUsageLimits.ts";
import {
  clampPercent,
  makeUnavailableUsageLimits,
  makeUsageLimits,
} from "@t3tools/provider-core/server/usageLimits";

/** A hub with its management key already read from wherever the setting keeps it. */
export interface CliproxyHub {
  readonly url: UsageLimitSourceConfig["url"];
  readonly managementKey: string;
}

const bare = (session: string) => session.replace(/^(claude|codex):/, "");

const AuthFile = Schema.Struct({
  id: Schema.String,
  auth_index: Schema.String,
  provider: Schema.String,
  email: Schema.optional(Schema.String),
  disabled: Schema.optional(Schema.Boolean),
  quota_router_subscription_ends_at: Schema.optional(Schema.Unknown),
  id_token: Schema.optional(
    Schema.Struct({
      chatgpt_account_id: Schema.optional(Schema.String),
      chatgpt_plan_type: Schema.optional(Schema.String),
      plan_type: Schema.optional(Schema.String),
    }),
  ),
});
const AuthFiles = Schema.Struct({ files: Schema.Array(AuthFile) });
const AuthFileModels = Schema.Struct({
  models: Schema.Array(Schema.Struct({ id: Schema.String })),
});
const ApiResponse = Schema.Struct({ status_code: Schema.Number, body: Schema.String });
const CodexWindow = Schema.Struct({
  used_percent: Schema.Number,
  reset_at: Schema.optional(Schema.NullOr(Schema.Number)),
  limit_window_seconds: Schema.optional(Schema.Number),
});
const CodexUsage = Schema.Struct({
  plan_type: Schema.optional(Schema.String),
  rate_limit_reached_type: Schema.optional(Schema.NullOr(Schema.Struct({ type: Schema.String }))),
  rate_limit: Schema.NullOr(
    Schema.Struct({
      primary_window: Schema.optional(Schema.NullOr(CodexWindow)),
      secondary_window: Schema.optional(Schema.NullOr(CodexWindow)),
    }),
  ),
  // Fork: pay-as-you-go credits; the balance arrives as decimal text or a number.
  credits: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        has_credits: Schema.optional(Schema.NullOr(Schema.Boolean)),
        unlimited: Schema.optional(Schema.NullOr(Schema.Boolean)),
        balance: Schema.optional(Schema.NullOr(Schema.Union([Schema.String, Schema.Number]))),
      }),
    ),
  ),
});
const OPTIONAL_HUB_CALL_TIMEOUT = "2 seconds";
// The usage endpoint can report a window without a utilization, as the CLI's own schema allows.
const ClaudeWindow = Schema.Struct({
  utilization: Schema.NullOr(Schema.Number),
  resets_at: Schema.NullOr(Schema.String),
});
const ClaudeUsage = Schema.Struct({
  five_hour: Schema.optional(Schema.NullOr(ClaudeWindow)),
  seven_day: Schema.optional(Schema.NullOr(ClaudeWindow)),
  spend: Schema.optional(Schema.Unknown),
  extra_usage: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        is_enabled: Schema.Boolean,
        monthly_limit: Schema.NullOr(Schema.Number),
        used_credits: Schema.NullOr(Schema.Number),
        utilization: Schema.NullOr(Schema.Number),
      }),
    ),
  ),
  limits: Schema.optional(
    Schema.Array(
      Schema.Struct({
        kind: Schema.String,
        percent: Schema.optional(Schema.NullOr(Schema.Number)),
        resets_at: Schema.optional(Schema.NullOr(Schema.String)),
        scope: Schema.optional(
          Schema.NullOr(
            Schema.Struct({
              model: Schema.optional(Schema.NullOr(Schema.Struct({ display_name: Schema.String }))),
            }),
          ),
        ),
      }),
    ),
  ),
});
const CreditList = Schema.Struct({
  credits: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      status: Schema.String,
      reset_type: Schema.String,
      expires_at: Schema.String,
    }),
  ),
});

/** A held request from `GET control`; pin holds without a known reset repeat `releaseAt`. */
interface RouterHold extends Pick<
  ClaudeKeepWarmHold,
  "cache" | "refresh" | "cacheExpiresAt" | "accountSpent"
> {
  readonly kind?: "pin";
  readonly reason?: "short_cap";
  readonly protectedReserve?: true;
  readonly waitingForAccount?: true;
  readonly usageHoldOverride?: true;
  readonly paced?: true;
  readonly session: string;
  readonly account: string | undefined;
  readonly releaseAt: string;
  readonly resetAt: string;
  readonly quotaWaitSince?: string;
  readonly quotaWaitSessionOnly?: true;
  readonly resetUnknown?: boolean;
  readonly staysOnPinChange?: boolean;
  readonly window?: "7d";
}

// Since 0.27.0 a pin change wakes held requests to be placed again.
const movesHeldOnPinChange = (version: string | undefined) => {
  const [major = 0, minor = 0] = (version ?? "").split(".").map((part) => Number.parseInt(part));
  return major > 0 || minor >= 27;
};

const Control = Schema.Struct({
  codex_credits: Schema.optional(CodexCreditPolicy),
  idle_compaction: Schema.optional(Schema.Boolean),
  idle_compaction_without_deadline: Schema.optional(Schema.Boolean),
  usage_override: Schema.optional(Schema.Boolean),
  keep_warm_releases: Schema.optional(
    Schema.NullOr(
      Schema.Array(
        Schema.Struct({
          session: Schema.String,
          override: Schema.optional(Schema.Boolean),
        }),
      ),
    ),
  ),
  pin_renewal: Schema.optional(Schema.Boolean),
  pins: Schema.optional(
    Schema.NullOr(
      Schema.Array(
        Schema.Struct({
          session: Schema.String,
          account: Schema.String,
          stall: Schema.optional(Schema.Boolean),
          move: Schema.optional(Schema.Boolean),
          expires_at: Schema.optional(Schema.String),
        }),
      ),
    ),
  ),
  steers: Schema.optional(
    Schema.NullOr(
      Schema.Array(
        Schema.Struct({
          provider: Schema.String,
          account: Schema.String,
          expires_at: Schema.optional(Schema.String),
        }),
      ),
    ),
  ),
  held: Schema.optional(
    Schema.NullOr(
      Schema.Array(
        Schema.Struct({
          session: Schema.String,
          account: Schema.optional(Schema.String),
          since: Schema.optional(Schema.String),
          root_request: Schema.optional(Schema.Boolean),
          cache: Schema.optional(Schema.String),
          refresh: Schema.optional(Schema.String),
          cache_expires_at: Schema.optional(Schema.NullOr(Schema.String)),
          hold: Schema.optional(
            Schema.NullOr(
              Schema.Struct({
                kind: Schema.optional(Schema.String),
                rule: Schema.optional(Schema.String),
                used: Schema.optional(Schema.Number),
                cache: Schema.optional(
                  Schema.Struct({
                    state: Schema.optional(Schema.String),
                    expires_at: Schema.optional(Schema.String),
                  }),
                ),
              }),
            ),
          ),
          release_at: Schema.String,
          reset_at: Schema.optional(Schema.NullOr(Schema.String)),
          window: Schema.optional(Schema.String),
          kind: Schema.optional(Schema.String),
          // 0.27.0: "steer" marks a hold bound by the provider's stall steer instead of a pin.
          control: Schema.optional(Schema.String),
          reason: Schema.optional(Schema.String),
          // 0.47.0: when a paced session's account is back on pace; 0.56.0 adds worker pacing.
          paced_until: Schema.optional(Schema.NullOr(Schema.String)),
        }),
      ),
    ),
  ),
  // Quota router 0.12: declared subscription ends; 0.14.6: per-session safety-margin overrides.
  ends: Schema.optional(
    Schema.NullOr(
      Schema.Array(
        Schema.Struct({
          account: Schema.String,
          provider: Schema.optional(Schema.String),
          ends_at: Schema.String,
        }),
      ),
    ),
  ),
  margins: Schema.optional(
    Schema.NullOr(
      Schema.Array(
        Schema.Struct({
          session: Schema.String,
          headroom_scale: Schema.Number,
          expires_at: Schema.String,
          actor: Schema.optional(Schema.String),
        }),
      ),
    ),
  ),
  // Quota router 0.47: paced sessions.
  paced: RouterPacedSessions,
  // Quota router 0.26.0: the plugin's version.
  plugin: Schema.optional(
    Schema.NullOr(Schema.Struct({ version: Schema.optional(Schema.String) })),
  ),
  // Quota router 0.28: its alias for each host auth slot; null until it has listed them.
  accounts: Schema.optional(
    Schema.NullOr(
      Schema.Array(
        Schema.Struct({
          account: Schema.String,
          provider: Schema.String,
          auth_index: Schema.optional(Schema.String),
          legacy_account: Schema.optional(Schema.String),
          // 0.47: how far each window's use is ahead of its pace line.
          pace: RouterAccountPace,
        }),
      ),
    ),
  ),
});

/**
 * A router's `accounts` from GET control: a list names every account, null means it has not
 * listed them yet, and undefined (routers before 0.28.0) means T3 computes the legacy aliases.
 */
export type RouterListing = (typeof Control.Type)["accounts"];

type RouterHeldRow = NonNullable<(typeof Control.Type)["held"]>[number];

// Go writes RFC3339 with nanoseconds or offsets; clients compare ISO strings.
const holdTime = (value: string | null | undefined) =>
  value ? Option.getOrNull(Option.map(DateTime.make(value), DateTime.formatIso)) : null;

export function routerHoldRequestEvidence(held: RouterHeldRow, version: string | undefined) {
  const isPaced = held.reason === "worker_pace" || held.reason === "paced_session";
  const resetAt = (isPaced ? holdTime(held.paced_until) : null) ?? holdTime(held.reset_at);
  // 0.47.1 used the pin kind for warm pacing; 0.69+ uses it when a refresh is unavailable.
  const keepWarmKind =
    (held.kind === "keep_warm" && held.hold?.kind !== "pin_wait") ||
    (/^0\.47\.[01](?:$|[-+])/.test(version ?? "") &&
      held.reason === "paced_session" &&
      resetAt !== null);
  const pinKind = held.kind === undefined || held.kind === "pin" || held.hold?.kind === "pin_wait";
  const warmOrigin =
    keepWarmKind ||
    (held.hold?.kind !== "pin_wait" &&
      (held.hold?.kind === "keep_warm" || held.hold?.rule?.startsWith("keep_warm.") === true));
  const since = holdTime(held.since);
  // Native child requests share their root's session. Only the router can identify a root pick.
  const verifiedRoot =
    since !== null &&
    held.root_request === true &&
    held.control !== "steer" &&
    (warmOrigin
      ? held.account !== undefined && held.account !== ""
      : pinKind && (resetAt === null || held.window === "5h" || held.window === "7d"));
  const waitEvidence = {
    ...((verifiedRoot || warmOrigin) && since !== null ? { quotaWaitSince: since } : {}),
    ...(warmOrigin && since !== null && !verifiedRoot
      ? { quotaWaitSessionOnly: true as const }
      : {}),
  };
  return { isPaced, resetAt, keepWarmKind, pinKind, verifiedRoot, waitEvidence };
}

export function routerHoldCacheEvidence(held: RouterHeldRow): typeof RouterHoldCache.Type {
  const cacheState = held.cache ?? held.hold?.cache?.state;
  const cache = cacheState === "warm" || cacheState === "cold" ? cacheState : undefined;
  const excluded = held.reason === "excluded" || held.reason === "proxy_excluded";
  const admission = held.reason === "no_room" || held.hold?.rule?.startsWith("admission.") === true;
  const refresh =
    held.refresh === "scheduled" || held.refresh === "none"
      ? held.refresh
      : excluded
        ? "none"
        : undefined;
  const expiryText = held.cache_expires_at ?? held.hold?.cache?.expires_at;
  const expiry = expiryText ? Option.getOrNull(DateTime.make(expiryText)) : null;
  // Admission refusals also cover missing readings, reserved headroom and failed booking.
  const accountSpent =
    held.reason === "quota_spent" ||
    (held.hold?.kind === "physical_exhaustion" &&
      held.hold.rule?.startsWith("keep_warm.") === true) ||
    (!admission && (held.hold?.used ?? 0) >= 1 && held.reason === "quota_margin");
  return {
    ...(cache === undefined ? {} : { cache }),
    ...(refresh === undefined ? {} : { refresh }),
    ...(expiry === null ? {} : { cacheExpiresAt: DateTime.formatIso(expiry) }),
    ...(accountSpent ? { accountSpent: true } : {}),
    ...(excluded || admission || held.reason === "quota_unknown" || held.reason === "account_bound"
      ? { releaseBlocked: true }
      : {}),
  };
}

const CodexQuotaPreview = Schema.Struct({
  protected: Schema.Boolean,
  state: Schema.Literals(["unknown", "available", "limited"]),
  account: Schema.optional(Schema.String),
  reset_at: Schema.optional(IsoDateTime),
  expected_at: Schema.optional(IsoDateTime),
  expires_at: Schema.optional(IsoDateTime),
  hold_for_expectation: Schema.Boolean,
  revision: Schema.String,
});
const decodeCodexQuotaPreview = Schema.decodeUnknownOption(CodexQuotaPreview);

// Fork: quota-router 0.22 previews the account its next pick for a session would use.
const NextPick = Schema.Struct({
  codex_quota: Schema.optional(Schema.Unknown),
  account: Schema.optional(Schema.NullOr(Schema.String)),
  basis: Schema.optional(Schema.String),
  reset_at: Schema.optional(Schema.NullOr(Schema.String)),
  // Quota router 0.24: an account-bound conversation's established account.
  owner: Schema.optional(Schema.NullOr(Schema.String)),
  // Newer routers: the request kind answered for, the conversation's account now, and the
  // context size at which the small-context switch can change the pick.
  kind: Schema.optional(Schema.String),
  current: Schema.optional(Schema.NullOr(Schema.String)),
  switch_below_context_tokens: Schema.optional(Schema.NullOr(Schema.Number)),
});

// Fork: quota router 0.62 reports the accounts it moved a session off silently after a usage limit.
const SubscriptionOutcomes = Schema.Struct({
  switches: Schema.NullOr(
    Schema.Array(
      Schema.Struct({
        id: Schema.String,
        from_account: Schema.String,
        to_account: Schema.String,
        reason: Schema.String,
        at: Schema.String,
      }),
    ),
  ),
});
const decodeSubscriptionOutcomes = Schema.decodeUnknownEffect(SubscriptionOutcomes);

const decodeCacheExpiry = Schema.decodeUnknownEffect(
  Schema.NullOr(
    Schema.Struct({ expires_at: Schema.String, ttl_ms: Schema.Literals([300_000, 3_600_000]) }),
  ),
);

// The proxy returns JSON null, not {}, when it has no aliases.
const ModelAliasList = Schema.Struct({
  "oauth-model-alias": Schema.NullOr(
    Schema.Record(
      Schema.String,
      Schema.NullOr(Schema.Array(Schema.Struct({ name: Schema.String, alias: Schema.String }))),
    ),
  ),
});
const decodeAuthFiles = Schema.decodeUnknownEffect(AuthFiles);
const decodeModelAliasList = Schema.decodeUnknownEffect(ModelAliasList);

/**
 * Retired ID -> served model, per channel, from `oauth-model-alias`. Matching is exact, as the
 * proxy's is apart from case; entries naming themselves or a second target for one ID are dropped.
 */
export const modelAliasMap = (
  list: (typeof ModelAliasList)["Type"],
): Record<string, Record<string, string>> => {
  const out: Record<string, Record<string, string>> = {};
  for (const [channel, entries] of Object.entries(list["oauth-model-alias"] ?? {})) {
    const aliases: Record<string, string> = {};
    for (const entry of entries ?? []) {
      const alias = entry.alias.trim();
      const name = entry.name.trim();
      if (alias === "" || name === "" || alias === name || Object.hasOwn(aliases, alias)) continue;
      aliases[alias] = name;
    }
    if (Object.keys(aliases).length > 0) out[channel.trim().toLowerCase()] = aliases;
  }
  return out;
};
const decodeControl = Schema.decodeUnknownEffect(Control);
const decodeNextPick = Schema.decodeUnknownEffect(NextPick);
const decodeAuthFileModels = Schema.decodeUnknownEffect(AuthFileModels);
const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const decodeApiResponse = Schema.decodeUnknownEffect(ApiResponse);
const decodeCreditList = Schema.decodeUnknownEffect(Schema.fromJsonString(CreditList));
const decodeClaudeUsage = Schema.decodeUnknownEffect(Schema.fromJsonString(ClaudeUsage));
// Fork: the OAuth profile names the account's plan, which idle compaction weighs its costs by.
const ClaudeProfile = Schema.Struct({
  organization: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        organization_type: Schema.optional(Schema.NullOr(Schema.String)),
        plan_display_name: Schema.optional(Schema.NullOr(Schema.String)),
        rate_limit_tier: Schema.optional(Schema.NullOr(Schema.String)),
      }),
    ),
  ),
});
const decodeClaudeProfile = Schema.decodeUnknownEffect(Schema.fromJsonString(ClaudeProfile));
// Plans change rarely; this bounds how long a changed one shows the old name.
const PLAN_REREAD_MS = 6 * 60 * 60 * 1000;
const PLAN_RETRY_MS = 30 * 60 * 1000;
const CLAUDE_PLAN_NAMES: Record<string, string> = {
  claude_pro: "Claude Pro",
  claude_max: "Claude Max",
  claude_ultra: "Claude Ultra",
  claude_team: "Claude Team",
  claude_enterprise: "Claude Enterprise",
};
/** "Claude Max 5x" from a profile; undefined for a plan it does not name. */
const claudePlanName = (profile: typeof ClaudeProfile.Type) => {
  const organization = profile.organization;
  const displayName = organization?.plan_display_name
    ?.trim()
    .toLowerCase()
    .replace(/^claude\s+/, "");
  const tier = organization?.rate_limit_tier;
  if (
    displayName === "ultra" ||
    displayName === "max 20x" ||
    tier === "default_claude_ultra_10x" ||
    tier === "default_claude_max_20x"
  )
    return "Claude Ultra";
  if (organization?.organization_type === "claude_max" && tier === "default_claude_max_5x")
    return "Claude Max 5x";
  return CLAUDE_PLAN_NAMES[organization?.organization_type ?? ""];
};
const decodeCodexUsage = Schema.decodeUnknownEffect(Schema.fromJsonString(CodexUsage));
const GROK_USAGE_URL = "https://cli-chat-proxy.grok.com/v1/billing?format=credits";
const GrokUsageResponse = Schema.Struct({
  config: Schema.optional(
    Schema.Struct({
      creditUsagePercent: Schema.optional(Schema.Number),
      currentPeriod: Schema.optional(
        Schema.Struct({
          type: Schema.optional(Schema.String),
          start: Schema.optional(Schema.Unknown),
          end: Schema.optional(Schema.String),
        }),
      ),
    }),
  ),
});

function parsePeriodBoundary(value: string | undefined) {
  if (
    !value ||
    value !== value.trim() ||
    !/^(?:\d{4}|[+-]\d{6})-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])T(?:(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d(?:\.\d+)?)?|24:00(?::00(?:\.0+)?)?)(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/.test(
      value,
    )
  ) {
    return Number.NaN;
  }
  // Date parsing can normalize impossible calendar dates instead of rejecting them.
  const datePart = value.slice(0, value.indexOf("T"));
  const date = DateTime.make(`${datePart}T00:00:00.000Z`);
  if (Option.isNone(date)) return Number.NaN;
  const parts = DateTime.toPartsUtc(date.value);
  if (parts.month !== Number(datePart.slice(-5, -3)) || parts.day !== Number(datePart.slice(-2))) {
    return Number.NaN;
  }
  return Date.parse(value);
}

function grokUsageResponseToLimits(response: typeof GrokUsageResponse.Type, checkedAt: string) {
  const period = response.config?.currentPeriod;
  const periodType = period?.type?.replace(/^USAGE_PERIOD_TYPE_/, "");
  const kind = periodType === "WEEKLY" ? "weekly" : periodType === "MONTHLY" ? "monthly" : "other";
  const start = typeof period?.start === "string" ? parsePeriodBoundary(period.start) : NaN;
  const end = parsePeriodBoundary(period?.end);
  const windowDurationMins = Math.round((end - start) / 60_000);
  let usedPercent = response.config?.creditUsagePercent;
  if (usedPercent === undefined && (kind === "weekly" || kind === "monthly") && start < end) {
    // Grok omits a zero percentage while retaining the complete subscription period.
    usedPercent = 0;
  }
  if (usedPercent === undefined || !Number.isFinite(usedPercent)) {
    return makeUsageLimits({ checkedAt, windows: [] });
  }
  const reset = period?.end ? DateTime.make(period.end) : Option.none();
  const window: ServerProviderUsageWindow = {
    id: "subscription",
    kind,
    label: kind === "weekly" ? "Weekly" : kind === "monthly" ? "Monthly" : "Subscription",
    usedPercent: clampPercent(usedPercent),
    ...(Option.isSome(reset) ? { resetsAt: DateTime.formatIso(reset.value) } : {}),
    ...(windowDurationMins > 0 ? { windowDurationMins } : {}),
  };
  return makeUsageLimits({ checkedAt, windows: [window] });
}

const decodeGrokUsage = Schema.decodeUnknownEffect(Schema.fromJsonString(GrokUsageResponse));
const encodeAliasInput = Schema.encodeEffect(
  Schema.fromJsonString(Schema.Tuple([Schema.String, Schema.String])),
);
const isUsageLimitSourceError = Schema.is(UsageLimitSourceError);

// Extra CAs can fix untrusted chains; expiry/hostname failures report codes only.
const UNTRUSTED_CERTIFICATE_CODES = new Set([
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
]);

// fetch wraps Node error codes in generic TypeErrors.
const nodeErrorCode = (cause: unknown) => {
  for (let error = cause, depth = 0; error instanceof Error && depth < 3; depth += 1) {
    const code = (error as { readonly code?: unknown }).code;
    if (typeof code === "string" && /^[A-Z0-9_]{1,64}$/.test(code)) return code;
    error = error.cause;
  }
  return undefined;
};

// Hub responses can contain credentials; expose only failure kind, HTTP status or Node code.
const describeManagementFailure = (error: unknown) => {
  if (Cause.isTimeoutError(error)) return "The hub did not answer within 15 seconds.";
  if (HttpClientError.isHttpClientError(error)) {
    const reason = error.reason;
    if (reason._tag === "StatusCodeError") {
      return `The hub answered with HTTP ${reason.response.status}.`;
    }
    const code = reason._tag === "TransportError" ? nodeErrorCode(reason.cause) : undefined;
    if (code !== undefined && UNTRUSTED_CERTIFICATE_CODES.has(code)) {
      return `The hub's TLS certificate is not trusted (${code}). If it comes from a private CA, add that CA to NODE_EXTRA_CA_CERTS.`;
    }
    if (code !== undefined) return `The hub request failed (${code}).`;
  }
  return "The hub management request failed.";
};
const decodeConsumeResponse = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      code: Schema.Literals(["reset", "nothing_to_reset", "no_credit", "already_redeemed"]),
    }),
  ),
);

const CODEX_BASE = "https://chatgpt.com/backend-api/wham";
const CREDIT_URL = `${CODEX_BASE}/rate-limit-reset-credits`;

const CREDIT_REDEEM_NAMESPACE = new Uint8Array([
  0x6f, 0x1c, 0x2a, 0x9e, 0x2d, 0x4b, 0x4c, 0x1e, 0x9a, 0x7f, 0x3b, 0x8d, 0x5e, 0x0c, 0x1a, 0x42,
]);

// UUIDv5 per account and credit also deduplicates retries across T3 environments.
const creditRedeemRequestId = Effect.fn("CliproxyApi.creditRedeemRequestId")(function* (
  accountId: string,
  creditId: string,
) {
  const digest = yield* Digest.Digest;
  const name = new TextEncoder().encode(`${accountId}:${creditId}`);
  const input = new Uint8Array(CREDIT_REDEEM_NAMESPACE.length + name.length);
  input.set(CREDIT_REDEEM_NAMESPACE);
  input.set(name, CREDIT_REDEEM_NAMESPACE.length);
  const bytes = (yield* digest.digest(Digest.sha1, input).pipe(Effect.orDie)).slice(0, 16);
  bytes[6] = (bytes[6]! & 0x0f) | 0x50;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = Hex.encode(bytes);
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
});

type AuthFile = typeof AuthFile.Type;
/** Sends one upstream request with the account's token, as GET or as a JSON POST of `data`. */
type HubCall = (
  url: string,
  data?: unknown,
) => Effect.Effect<string, UsageLimitSourceError | Schema.SchemaError>;
type HubReading = Omit<UsageLimitSourceAccount, "id" | "driver">;
interface HubProvider {
  readonly driver: ProviderDriverKind;
  readonly header: (account: AuthFile) => Record<string, string>;
  /** Fork: a plan name the usage reading lacks, read apart from it (see `planNames`). */
  readonly readPlan?: (
    call: HubCall,
  ) => Effect.Effect<string | undefined, UsageLimitSourceError | Schema.SchemaError>;
  readonly read: (input: {
    readonly account: AuthFile;
    readonly call: HubCall;
    readonly checkedAt: string;
  }) => Effect.Effect<HubReading, UsageLimitSourceError | Schema.SchemaError>;
}

const listedIdentity = (account: AuthFile) => {
  const subscriptionEnd =
    typeof account.quota_router_subscription_ends_at === "string"
      ? Option.getOrUndefined(DateTime.make(account.quota_router_subscription_ends_at))
      : undefined;
  return {
    ...(subscriptionEnd ? { subscriptionEndsAt: DateTime.formatIso(subscriptionEnd) } : {}),
    ...(account.email ? { email: account.email } : {}),
    ...(account.id_token?.chatgpt_account_id?.trim()
      ? { workspaceId: account.id_token.chatgpt_account_id.trim() }
      : {}),
  };
};

const credits = Effect.fn("CliproxyApi.credits")(function* (call: HubCall) {
  const response = yield* decodeCreditList(yield* call(CREDIT_URL));
  const now = DateTime.toEpochMillis(yield* DateTime.now);
  return response.credits
    .filter(
      (credit) =>
        credit.reset_type === "codex_rate_limits" &&
        credit.status === "available" &&
        Date.parse(credit.expires_at) > now,
    )
    .toSorted((a, b) => Date.parse(a.expires_at) - Date.parse(b.expires_at));
});

const CODEX_HUB: HubProvider = {
  driver: ProviderDriverKind.make("codex"),
  header: (account) => ({
    Authorization: "Bearer $TOKEN$",
    "Content-Type": "application/json",
    "OpenAI-Beta": "codex-1",
    Originator: "Codex Desktop",
    ...(account.id_token?.chatgpt_account_id
      ? { "Chatgpt-Account-Id": account.id_token.chatgpt_account_id }
      : {}),
  }),
  read: Effect.fnUntraced(function* ({ account, call, checkedAt }) {
    const [usage, available] = yield* Effect.all(
      [
        call(`${CODEX_BASE}/usage`).pipe(Effect.flatMap(decodeCodexUsage)),
        credits(call).pipe(
          Effect.timeoutOption(OPTIONAL_HUB_CALL_TIMEOUT),
          Effect.map(Option.getOrUndefined),
          Effect.orElseSucceed(() => undefined),
        ),
      ],
      { concurrency: 2 },
    );
    const toWindow = (window: typeof CodexWindow.Type | null | undefined) =>
      window
        ? {
            usedPercent: window.used_percent,
            resetsAt: window.reset_at ?? null,
            ...(window.limit_window_seconds === undefined
              ? {}
              : { windowDurationMins: window.limit_window_seconds / 60 }),
          }
        : null;
    const next = available?.[0];
    const planType =
      usage.plan_type ?? account.id_token?.plan_type ?? account.id_token?.chatgpt_plan_type;
    return {
      ...listedIdentity(account),
      plan: codexPlanLabel(planType),
      usageLimits: {
        ...codexRateLimitsToLimits({
          checkedAt,
          snapshot: {
            planType: planType ?? null,
            rateLimitReachedType: usage.rate_limit_reached_type?.type ?? null,
            primary: toWindow(usage.rate_limit?.primary_window),
            secondary: toWindow(usage.rate_limit?.secondary_window),
            credits: usage.credits
              ? {
                  hasCredits: usage.credits.has_credits ?? false,
                  unlimited: usage.credits.unlimited ?? false,
                  balance: usage.credits.balance == null ? null : String(usage.credits.balance),
                }
              : null,
          },
        }),
        ...(available
          ? {
              resetCredits: {
                availableCount: available.length,
                ...(next
                  ? {
                      nextCreditId: next.id,
                      nextExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(next.expires_at)),
                    }
                  : {}),
              },
            }
          : {}),
      },
    };
  }),
};

const GROK_CLI_VERSION = "1.0.77";

// Keyed by the auth-files `provider`; accounts of any other provider are skipped.
const HUB_PROVIDERS = new Map<string, HubProvider>([
  ["codex", CODEX_HUB],
  [
    "claude",
    {
      driver: ProviderDriverKind.make("claudeAgent"),
      header: () => ({
        Authorization: "Bearer $TOKEN$",
        "anthropic-beta": "oauth-2025-04-20",
        // The OAuth usage endpoint can return 429 without a Claude Code user agent.
        "User-Agent": "claude-code/2.1.273",
      }),
      readPlan: (call) =>
        call("https://api.anthropic.com/api/oauth/profile").pipe(
          Effect.flatMap(decodeClaudeProfile),
          Effect.map(claudePlanName),
        ),
      read: Effect.fnUntraced(function* ({ account, call, checkedAt }) {
        const usage = yield* decodeClaudeUsage(
          yield* call("https://api.anthropic.com/api/oauth/usage"),
        );
        const model_scoped = (usage.limits ?? []).flatMap((limit) =>
          limit.kind === "weekly_scoped" && limit.scope?.model && typeof limit.percent === "number"
            ? [
                {
                  display_name: limit.scope.model.display_name,
                  utilization: limit.percent,
                  resets_at: limit.resets_at ?? null,
                },
              ]
            : [],
        );
        const rateLimits = {
          five_hour: usage.five_hour ?? null,
          seven_day: usage.seven_day ?? null,
          model_scoped,
          spend: usage.spend,
          extra_usage: usage.extra_usage ?? null,
        };
        return {
          ...listedIdentity(account),
          plan: "Claude Subscription",
          usageLimits: claudeUsageResponseToLimits({
            checkedAt,
            response: { rate_limits_available: true, rate_limits: rateLimits },
          }).limits,
        };
      }),
    },
  ],
  [
    "xai",
    {
      driver: ProviderDriverKind.make("grok"),
      header: () => ({
        Authorization: "Bearer $TOKEN$",
        "x-xai-token-auth": "xai-grok-cli",
        "x-grok-client-version": GROK_CLI_VERSION,
        "User-Agent": `grok-cli/${GROK_CLI_VERSION}`,
      }),
      read: Effect.fnUntraced(function* ({ account, call, checkedAt }) {
        const usage = yield* decodeGrokUsage(yield* call(GROK_USAGE_URL));
        return {
          ...listedIdentity(account),
          usageLimits: grokUsageResponseToLimits(usage, checkedAt),
        };
      }),
    },
  ],
]);

/** The router's provider name for a driver whose sessions it can pin. */
const ROUTER_PROVIDERS = { claudeAgent: "claude", codex: "codex" } as const;
export type RouterProvider = (typeof ROUTER_PROVIDERS)[keyof typeof ROUTER_PROVIDERS];
export const routerProviderOf = (driver: string): RouterProvider | undefined =>
  Object.hasOwn(ROUTER_PROVIDERS, driver)
    ? ROUTER_PROVIDERS[driver as keyof typeof ROUTER_PROVIDERS]
    : undefined;

export const makeCliproxyApi = Effect.gen(function* () {
  const client = yield* HttpClient.HttpClient;
  const digest = yield* Digest.Digest;
  const mac = yield* Mac.Mac;
  // Fork: plan names by hub, provider, auth index and email. Read off the quota path, so a slow
  // profile cannot delay a reading that reset detection waits for; a failed read keeps the last.
  // An attempt is recorded before it starts, so each account reads at most once per interval.
  const planNames = new Map<
    string,
    {
      readonly observation?: { readonly plan: string; readonly planObservedAt: string };
      readonly attemptMs: number;
      readonly ok: boolean;
    }
  >();
  const planReadFibers = new Set<Fiber.Fiber<void>>();

  const management = Effect.fn("CliproxyApi.management")(function* (
    hub: CliproxyHub,
    path: string,
    body?: unknown,
    // `conflict` replaces the generic text for an HTTP 409, whose body stays unread like any other.
    options: { readonly method?: "DELETE" | "PUT"; readonly conflict?: string } = {},
  ) {
    const url = yield* Effect.try({
      try: () => {
        const base = new URL(hub.url);
        // Users often paste the hub's web panel URL, which ends in management.html.
        base.pathname = base.pathname.replace(/(\/management\.html)?\/?$/i, "/");
        return new URL(`v0/management/${path}`, base).toString();
      },
      catch: () => new UsageLimitSourceError({ detail: "The hub URL is not valid." }),
    });
    const request = (
      body === undefined
        ? HttpClientRequest.get(url)
        : HttpClientRequest.make(options.method ?? "POST")(url)
    ).pipe(HttpClientRequest.setHeader("Authorization", `Bearer ${hub.managementKey}`));
    const response = yield* client
      .execute(body === undefined ? request : request.pipe(HttpClientRequest.bodyJsonUnsafe(body)))
      .pipe(
        Effect.flatMap(HttpClientResponse.filterStatusOk),
        Effect.flatMap((response) => response.json),
        Effect.timeout("15 seconds"),
        Effect.mapError(
          (error) =>
            new UsageLimitSourceError({
              detail:
                options.conflict !== undefined &&
                HttpClientError.isHttpClientError(error) &&
                error.reason._tag === "StatusCodeError" &&
                error.reason.response.status === 409
                  ? options.conflict
                  : describeManagementFailure(error),
            }),
        ),
      );
    return response;
  });

  const authFiles = Effect.fn("CliproxyApi.authFiles")(function* (hub: CliproxyHub) {
    const response = yield* management(hub, "auth-files");
    return (yield* decodeAuthFiles(response)).files;
  });

  // Older hubs lack this endpoint; the account then counts for every model of its driver.
  const routedModels = Effect.fn("CliproxyApi.routedModels")(function* (
    hub: CliproxyHub,
    account: AuthFile,
  ) {
    const response = yield* management(
      hub,
      `auth-files/models?name=${encodeURIComponent(account.id)}`,
    );
    return (yield* decodeAuthFileModels(response)).models.flatMap(({ id }) =>
      id.trim() ? [id.trim()] : [],
    );
  });

  const apiCall = Effect.fn("CliproxyApi.apiCall")(function* (
    hub: CliproxyHub,
    account: AuthFile,
    header: Record<string, string>,
    url: string,
    data?: unknown,
  ) {
    const raw = yield* management(hub, "api-call", {
      auth_index: account.auth_index,
      method: data === undefined ? "GET" : "POST",
      url,
      header,
      ...(data === undefined ? {} : { data: yield* encodeJson(data) }),
    });
    const response = yield* decodeApiResponse(raw);
    if (response.status_code < 200 || response.status_code >= 300) {
      return yield* new UsageLimitSourceError({
        detail: `The provider refused the hub request (HTTP ${response.status_code}).`,
      });
    }
    return response.body;
  });

  // A router before 0.28.0 names an account "account-" plus 16 hex of HMAC-SHA256, keyed by the
  // management key, over JSON.stringify([provider, auth_index]); later ones publish their aliases.
  const routerAliasOf = Effect.fn("CliproxyApi.routerAliasOf")(function* (
    hub: CliproxyHub,
    account: AuthFile,
    listing: RouterListing,
  ) {
    if (listing !== undefined) {
      return listing?.find(
        (entry) => entry.provider === account.provider && entry.auth_index === account.auth_index,
      )?.account;
    }
    const utf8 = (value: string) => new TextEncoder().encode(value);
    const key = yield* Mac.key(Mac.hmacSha256, utf8(hub.managementKey));
    const signed = yield* encodeAliasInput([account.provider, account.auth_index]);
    return `account-${Hex.encode(yield* mac.sign(key, utf8(signed))).slice(0, 16)}`;
  });

  const readAccount = Effect.fn("CliproxyApi.readAccount")(function* (
    hub: CliproxyHub,
    account: AuthFile,
    provider: HubProvider,
    listing: Effect.Effect<RouterListing>,
  ) {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    const call: HubCall = (url, data) => apiCall(hub, account, provider.header(account), url, data);
    const planKey = [hub.url, account.provider, account.auth_index, account.email ?? ""].join("\n");
    const known = planNames.get(planKey);
    const nowMs = Date.parse(checkedAt);
    if (
      provider.readPlan !== undefined &&
      (known === undefined ||
        nowMs - known.attemptMs >= (known.ok ? PLAN_REREAD_MS : PLAN_RETRY_MS))
    ) {
      const attempt = {
        ...(known?.observation === undefined ? {} : { observation: known.observation }),
        attemptMs: nowMs,
        ok: false,
      };
      planNames.set(planKey, attempt);
      const read = yield* Effect.forkDetach(
        provider.readPlan(call).pipe(
          Effect.timeout("10 seconds"),
          Effect.tap((plan) =>
            Effect.gen(function* () {
              if (plan === undefined) return;
              const planObservedAt = DateTime.formatIso(yield* DateTime.now);
              if (planNames.get(planKey) === attempt) {
                planNames.set(planKey, {
                  observation: { plan, planObservedAt },
                  attemptMs: nowMs,
                  ok: true,
                });
              }
            }),
          ),
          Effect.ignore,
        ),
      );
      planReadFibers.add(read);
      read.addObserver(() => planReadFibers.delete(read));
    }
    const [reading, routerAlias] = yield* Effect.all(
      [
        provider.read({ account, call, checkedAt }).pipe(
          Effect.catch((error) =>
            Effect.succeed({
              ...listedIdentity(account),
              usageLimits: makeUnavailableUsageLimits({
                checkedAt,
                reason: "probeFailed",
                // Source-error details are already credential-free (status codes only).
                message: isUsageLimitSourceError(error)
                  ? error.detail
                  : "The hub could not read this account's usage.",
              }),
            }),
          ),
        ),
        listing.pipe(
          Effect.flatMap((names) => routerAliasOf(hub, account, names)),
          Effect.orElseSucceed(() => undefined),
        ),
      ],
      { concurrency: "unbounded" },
    );
    return {
      id: account.id,
      driver: provider.driver,
      ...(routerAlias === undefined ? {} : { routerAlias }),
      ...reading,
      ...known?.observation,
    };
  });

  /** `listing` is the router's account listing, read only when the hub lists an account. */
  const readAccounts = Effect.fn("CliproxyApi.readAccounts")(function* (
    hub: CliproxyHub,
    listing: Effect.Effect<RouterListing> = Effect.undefined,
  ): Effect.fn.Return<
    {
      readonly accounts: ReadonlyArray<UsageLimitSourceAccount>;
      readonly unreadProviders: ReadonlyArray<string>;
    },
    UsageLimitSourceError
  > {
    const accounts = yield* authFiles(hub).pipe(
      Effect.mapError((error) =>
        isUsageLimitSourceError(error)
          ? error
          : new UsageLimitSourceError({ detail: "The hub could not list accounts." }),
      ),
    );
    const names = yield* Effect.cached(listing);
    const readable = accounts.flatMap((account) => {
      const provider = HUB_PROVIDERS.get(account.provider);
      return provider && !account.disabled ? [{ account, provider }] : [];
    });
    const unreadProviders = [
      ...new Set(
        accounts.flatMap((account) =>
          account.disabled || HUB_PROVIDERS.has(account.provider) || !account.provider.trim()
            ? []
            : [account.provider.trim()],
        ),
      ),
    ].toSorted();
    // Model lists are optional, so their lookups run apart from the quota reads and stop at one
    // short deadline; a slow lookup must not push a refresh past its budget.
    const [readings, models] = yield* Effect.all(
      [
        Effect.forEach(
          readable,
          ({ account, provider }) => readAccount(hub, account, provider, names),
          {
            concurrency: 16,
          },
        ),
        Effect.forEach(
          readable,
          ({ account }) =>
            routedModels(hub, account).pipe(
              Effect.timeoutOption("2 seconds"),
              Effect.orElseSucceed(() => Option.none()),
            ),
          { concurrency: "unbounded" },
        ),
      ],
      { concurrency: 2 },
    );
    return {
      accounts: readings.map((reading, index) => {
        const listed = models[index];
        return listed && Option.isSome(listed) ? { ...reading, models: listed.value } : reading;
      }),
      unreadProviders,
    };
  });

  const consume = Effect.fn("CliproxyApi.consume")(function* (
    hub: CliproxyHub,
    accountId: string,
    creditId: string,
  ): Effect.fn.Return<ProviderConsumeResetCreditResult, UsageLimitSourceError> {
    const operation = Effect.gen(function* () {
      const account = (yield* authFiles(hub)).find((account) => account.id === accountId);
      if (!account || account.disabled || account.provider !== "codex") {
        return yield* new UsageLimitSourceError({
          detail: "The Codex hub account is missing or disabled.",
        });
      }
      const body = yield* apiCall(
        hub,
        account,
        CODEX_HUB.header(account),
        `${CREDIT_URL}/consume`,
        {
          redeem_request_id: yield* creditRedeemRequestId(
            account.id_token?.chatgpt_account_id ?? account.id,
            creditId,
          ).pipe(Effect.provideService(Digest.Digest, digest)),
          credit_id: creditId,
        },
      );
      const response = yield* decodeConsumeResponse(body);
      const outcome = (
        {
          reset: "reset",
          nothing_to_reset: "nothingToReset",
          no_credit: "noCredit",
          already_redeemed: "alreadyRedeemed",
        } as const
      )[response.code];
      if (outcome !== "reset" && outcome !== "alreadyRedeemed") return { outcome };
      const cleared = yield* management(hub, "reset-quota", {
        auth_index: account.auth_index,
      }).pipe(Effect.result);
      return {
        outcome,
        ...(cleared._tag === "Failure"
          ? {
              warning:
                "Credit redeemed, but the hub cooldown could not be cleared. Routing may resume after its cooldown expires.",
            }
          : {}),
      } as const;
    });
    return yield* operation.pipe(
      Effect.mapError((error) =>
        isUsageLimitSourceError(error)
          ? error
          : new UsageLimitSourceError({
              detail: "The hub returned an unexpected reset-credit response.",
            }),
      ),
    );
  });
  // Quota-router control: keep-warm holds, and stall-pin holds (kind "pin", or no kind from older
  // routers; a pin's hold reports the session of the pin it follows, a parent's for a subagent).
  // Short-cap holds (0.40.0) also use kind "pin" but need no pin. Stall-steer holds are left out.
  // `listing` comes from the same read, to name the accounts.
  const keepWarmHolds = Effect.fn("CliproxyApi.keepWarmHolds")(function* (config: CliproxyHub) {
    const control = yield* management(config, "control").pipe(Effect.flatMap(decodeControl));
    const version = control.plugin?.version;
    const movesHeld = movesHeldOnPinChange(version);
    const override = control.usage_override ? { usageHoldOverride: true as const } : {};
    const stallPinned = new Map(
      (control.pins ?? [])
        .filter((pin) => pin.stall === true)
        .map((pin) => [bare(pin.session), pin.account]),
    );
    const holds = (control.held ?? []).flatMap((held): ReadonlyArray<RouterHold> => {
      const releaseAt = holdTime(held.release_at);
      if (releaseAt === null || held.control === "steer") return [];
      const { isPaced, resetAt, keepWarmKind, pinKind, waitEvidence } = routerHoldRequestEvidence(
        held,
        version,
      );
      const paced = isPaced ? { paced: true as const } : {};
      const policy =
        held.reason === "short_cap"
          ? { reason: "short_cap" as const }
          : held.reason === "protected_reserve" || held.reason === "reserve"
            ? { protectedReserve: true as const }
            : {};
      const waitingAccount = stallPinned.get(bare(held.session));
      const waitsOnAccount =
        waitingAccount !== undefined &&
        (held.account === undefined || waitingAccount === held.account);
      const cacheEvidence = routerHoldCacheEvidence(held);
      const waitingForAccount = waitsOnAccount ? { waitingForAccount: true as const } : {};
      if (keepWarmKind) {
        return [
          {
            session: held.session,
            account: held.account ?? waitingAccount,
            ...waitingForAccount,
            ...cacheEvidence,
            ...policy,
            ...override,
            ...paced,
            releaseAt,
            resetAt: resetAt ?? releaseAt,
            ...(resetAt === null ? { resetUnknown: true as const } : {}),
            ...waitEvidence,
            // A paced session's keep-warm hold (router 0.47.2) waits on the weekly window.
            ...(held.window === "7d" ? { window: "7d" as const } : {}),
          },
        ];
      }
      if (!pinKind) return [];
      // Routers before 0.27.0 do not mark stall-steer holds, so only a listed stall pin counts.
      if (!movesHeld && waitingAccount === undefined) return [];
      return [
        {
          kind: "pin" as const,
          ...cacheEvidence,
          ...policy,
          ...override,
          ...paced,
          ...waitingForAccount,
          session: held.session,
          account: held.account ?? waitingAccount,
          releaseAt,
          resetAt: resetAt ?? releaseAt,
          ...waitEvidence,
          ...(resetAt === null ? { resetUnknown: true } : {}),
          ...(movesHeld ? {} : { staysOnPinChange: true }),
          ...(held.window === "7d" ? { window: "7d" as const } : {}),
        },
      ];
    });
    return { holds, listing: control.accounts };
  });

  /**
   * Forwards the sessions' held requests now and stops holding them until `expiresAt`. With
   * `switchAccount` (quota router 0.23.0) the router instead moves each conversation's held
   * requests to another account once one can take them, or answers 409 when the conversation has
   * no hold it may move; older routers treat it as a plain release.
   */
  const releaseKeepWarm = Effect.fn("CliproxyApi.releaseKeepWarm")(function* (
    config: CliproxyHub,
    sessions: ReadonlyArray<string>,
    expiresAt: string,
    switchAccount = false,
  ) {
    yield* management(
      config,
      "control/keep-warm",
      { sessions, expires_at: expiresAt, ...(switchAccount ? { switch: true } : {}) },
      { conflict: "This conversation cannot switch accounts right now." },
    );
  });

  // Undoes `releaseKeepWarm`: the sessions' later requests can be held again.
  const restoreKeepWarm = Effect.fn("CliproxyApi.restoreKeepWarm")(function* (
    config: CliproxyHub,
    sessions: ReadonlyArray<string>,
  ) {
    yield* management(config, "control/keep-warm", { sessions }, { method: "DELETE" });
  });

  const overrideUsageHold = Effect.fn("CliproxyApi.overrideUsageHold")(function* (
    config: CliproxyHub,
    session: string,
    expiresAt: string | null,
  ) {
    const body = { sessions: [session] };
    const control = yield* (
      expiresAt === null
        ? management(config, "control/keep-warm", body, { method: "DELETE" })
        : management(config, "control/keep-warm", {
            ...body,
            override: true,
            expires_at: expiresAt,
          })
    ).pipe(
      Effect.flatMap(decodeControl),
      Effect.catchTags({
        SchemaError: () =>
          Effect.fail(
            new UsageLimitSourceError({
              detail: "The hub returned an unexpected control response.",
            }),
          ),
      }),
    );
    const active = control.keep_warm_releases?.some(
      (entry) => bare(entry.session) === bare(session) && entry.override === true,
    );
    if (!control.usage_override || Boolean(active) !== (expiresAt !== null)) {
      return yield* new UsageLimitSourceError({
        detail: "The router did not confirm the usage hold override.",
      });
    }
  });

  /**
   * The quota router's reset for the account it would route this session to next. `null` means the
   * hub cannot preview picks (stock CLIProxyAPI or an older router); a known pick may still have an unknown reset.
   */
  const nextPickReset = Effect.fn("CliproxyApi.nextPickReset")(function* (
    config: CliproxyHub,
    input: {
      readonly provider: RouterProvider;
      readonly session?: string;
      readonly model?: string;
    },
  ) {
    const pick = yield* nextPick(config, input);
    // No account means the router could not tell (no pool for the provider), unlike an unknown reset.
    if (pick === null || pick.account === null) return null;
    // `resetsAt` is the next pick's; `lastAccount` is the conversation's account, else that pick.
    return { resetsAt: pick.resetsAt, lastAccount: pick.current ?? pick.owner ?? pick.account };
  });

  /**
   * The router's pick preview; null when the hub cannot preview picks. `kind` is the kind the
   * router answered for: null from routers that ignore the parameter and answer for the next
   * ordinary request. `keepWarm` says the requests carry `X-T3-Keep-Warm`, as Claude's do.
   */
  const nextPick = Effect.fn("CliproxyApi.nextPick")(function* (
    config: CliproxyHub,
    input: {
      readonly provider: RouterProvider;
      readonly session?: string;
      readonly account?: string;
      readonly model?: string;
      readonly kind?: "compaction";
      readonly keepWarm?: boolean;
    },
  ) {
    const query = new URLSearchParams({ provider: input.provider });
    if (input.session) query.set("session", input.session);
    if (input.account) query.set("account", input.account);
    if (input.model) query.set("model", input.model);
    if (input.kind) query.set("kind", input.kind);
    if (input.keepWarm) query.set("keep_warm", "1");
    const pick = yield* management(config, `control/next?${query}`).pipe(
      Effect.flatMap(decodeNextPick),
      Effect.tapError((error) =>
        Effect.logDebug("quota router could not preview its next pick", { error }),
      ),
      Effect.option,
    );
    if (Option.isNone(pick)) return null;
    const resetsAt = pick.value.reset_at
      ? Option.getOrNull(Option.map(DateTime.make(pick.value.reset_at), DateTime.formatIso))
      : null;
    const codexQuota = decodeCodexQuotaPreview(pick.value.codex_quota);
    return {
      account: pick.value.account ?? null,
      ...(Option.isSome(codexQuota) ? { codexQuota: codexQuota.value } : {}),
      owner: pick.value.owner ?? null,
      resetsAt,
      basis: pick.value.basis ?? null,
      kind: pick.value.kind ?? null,
      current: pick.value.current ?? null,
      switchBelowContextTokens: pick.value.switch_below_context_tokens ?? null,
    };
  });

  /**
   * The router's silent account switches for a session; null when the hub does not report them
   * (stock CLIProxyAPI or a router before 0.62). `session` is the native session id.
   */
  const accountSwitches = Effect.fn("CliproxyApi.accountSwitches")(function* (
    config: CliproxyHub,
    input: { readonly provider: RouterProvider; readonly session: string },
  ) {
    const query = new URLSearchParams({ provider: input.provider, session: input.session });
    const outcomes = yield* management(config, `control/subscription-outcomes?${query}`).pipe(
      Effect.flatMap(decodeSubscriptionOutcomes),
      Effect.tapError((error) =>
        Effect.logDebug("quota router could not report account switches", { error }),
      ),
      Effect.option,
    );
    if (Option.isNone(outcomes)) return null;
    return (outcomes.value.switches ?? []).flatMap((entry) => {
      const at = Option.getOrNull(Option.map(DateTime.make(entry.at), DateTime.formatIso));
      return at === null || entry.id === ""
        ? []
        : [
            {
              id: entry.id,
              from: entry.from_account,
              to: entry.to_account,
              reason: entry.reason,
              at,
            },
          ];
    });
  });

  const cacheExpiry = Effect.fn("CliproxyApi.cacheExpiry")(function* (
    config: CliproxyHub,
    session: string,
    messageId: string,
  ) {
    const messageHash = yield* digest
      .digestHex(Digest.sha256, new TextEncoder().encode(messageId))
      .pipe(Effect.orElseSucceed(() => ""));
    if (messageHash === "") return null;
    const query = new URLSearchParams({ session, message_hash: messageHash });
    const evidence = yield* management(config, `control/cache?${query}`).pipe(
      Effect.flatMap(decodeCacheExpiry),
      Effect.orElseSucceed(() => null),
    );
    if (evidence === null) return null;
    const expiresAt = Option.getOrNull(DateTime.make(evidence.expires_at));
    return expiresAt === null
      ? null
      : {
          promptCacheTtlMs: evidence.ttl_ms,
          promptCacheExpiresAt: DateTime.formatIso(expiresAt),
        };
  });

  const codexCreditPolicy = Effect.fn("CliproxyApi.codexCreditPolicy")(function* (
    config: CliproxyHub,
    change?: {
      readonly method: "PUT" | "DELETE";
      readonly body: {
        readonly enabled?: boolean;
        readonly expected_reset?: {
          readonly account?: string;
          readonly window: "5h" | "7d";
          readonly expected_at?: string;
          readonly date?: string;
          readonly timezone?: string;
          readonly source?: string;
        };
      };
    },
  ) {
    return yield* management(
      config,
      "control/codex-credits",
      change?.body,
      change === undefined ? {} : { method: change.method },
    ).pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(CodexCreditPolicy)),
      Effect.mapError((error) =>
        isUsageLimitSourceError(error)
          ? error
          : new UsageLimitSourceError({
              detail: "The router returned an invalid Codex credit policy.",
            }),
      ),
    );
  });

  const control = Effect.fn("CliproxyApi.control")(function* (config: CliproxyHub) {
    return yield* management(config, "control").pipe(
      Effect.flatMap(decodeControl),
      Effect.mapError((error) =>
        isUsageLimitSourceError(error)
          ? error
          : new UsageLimitSourceError({
              detail: "The hub returned an unexpected control response.",
            }),
      ),
    );
  });

  /** A failed explicit move can leave its pin behind. A failed renewal may leave an override. */
  const pin = Effect.fn("CliproxyApi.pin")(function* (
    config: CliproxyHub,
    input: {
      readonly sessions: ReadonlyArray<string>;
      readonly account: string;
      readonly stall: boolean;
      readonly expiresAt: string;
      readonly move?: boolean;
      readonly renew?: boolean;
    },
  ) {
    const response = yield* management(
      config,
      "control/pin",
      {
        sessions: input.sessions,
        account: input.account,
        stall: input.stall,
        expires_at: input.expiresAt,
        ...(input.move ? { move: true } : {}),
        ...(input.renew ? { renew: true } : {}),
      },
      { conflict: "The router refused the pin: this conversation is bound to another account." },
    ).pipe(
      Effect.tapError(() =>
        input.move && !input.renew
          ? unpin(config, input.sessions).pipe(Effect.ignore)
          : Effect.void,
      ),
    );
    if (!input.move) return;
    const reply = yield* decodeControl(response).pipe(Effect.option);
    if (input.renew && Option.isSome(reply) && reply.value.pin_renewal === true) return;
    const moved =
      Option.isSome(reply) &&
      input.sessions.every((session) =>
        (reply.value.pins ?? []).some((pin) => pin.session === session && pin.move === true),
      );
    if (moved) return;
    if (!input.renew || Option.isSome(reply)) {
      yield* unpin(config, input.sessions).pipe(Effect.ignore);
    }
    return yield* new UsageLimitSourceError({
      detail:
        "This CLI Proxy quota router cannot move an account-bound conversation. Update it to 0.24.0 or later.",
    });
  });

  /** Registers sessions as paced until `expiresAt`; posting again renews them. */
  const pace = Effect.fn("CliproxyApi.pace")(function* (
    config: CliproxyHub,
    sessions: ReadonlyArray<string>,
    windows: ReadonlyArray<PacedWindow>,
    expiresAt: string,
  ) {
    yield* management(config, PACED_PATH, pacedBody(sessions, windows, expiresAt));
  });

  const unpace = Effect.fn("CliproxyApi.unpace")(function* (
    config: CliproxyHub,
    sessions: ReadonlyArray<string>,
  ) {
    yield* management(config, PACED_PATH, unpacedBody(sessions), { method: "DELETE" });
  });

  const unpin = Effect.fn("CliproxyApi.unpin")(function* (
    config: CliproxyHub,
    sessions: ReadonlyArray<string>,
  ) {
    yield* management(config, "control/pin", { sessions }, { method: "DELETE" });
  });

  const steer = Effect.fn("CliproxyApi.steer")(function* (
    config: CliproxyHub,
    account: string,
    expiresAt: string,
  ) {
    yield* management(
      config,
      "control/steer",
      { account, expires_at: expiresAt },
      { method: "PUT" },
    );
  });

  const unsteer = Effect.fn("CliproxyApi.unsteer")(function* (
    config: CliproxyHub,
    provider: RouterProvider,
  ) {
    yield* management(config, "control/steer", { provider }, { method: "DELETE" });
  });

  /**
   * Sets (`headroomScale` 0 to 1, until `expiresAt`) or, with null, clears a Claude session's
   * safety-margin override; `actor` is the audit label the router lists with it.
   */
  const margin = Effect.fn("CliproxyApi.margin")(function* (
    config: CliproxyHub,
    input: {
      readonly sessions: ReadonlyArray<string>;
      readonly headroomScale: number | null;
      readonly expiresAt: string;
      readonly actor: string;
    },
  ) {
    yield* input.headroomScale === null
      ? management(
          config,
          "control/margin",
          { sessions: input.sessions, actor: input.actor },
          { method: "DELETE" },
        )
      : management(config, "control/margin", {
          sessions: input.sessions,
          headroom_scale: input.headroomScale,
          expires_at: input.expiresAt,
          actor: input.actor,
        });
  });

  /** Declares, or with null removes, the account's subscription end. */
  const subscriptionEnd = Effect.fn("CliproxyApi.subscriptionEnd")(function* (
    config: CliproxyHub,
    account: string,
    endsAt: string | null,
  ) {
    yield* management(
      config,
      "control/end",
      endsAt === null ? { account } : { account, ends_at: endsAt },
      { method: endsAt === null ? "DELETE" : "PUT" },
    );
  });

  const modelAliases = Effect.fn("CliproxyApi.modelAliases")(function* (hub: CliproxyHub) {
    const response = yield* management(hub, "oauth-model-alias");
    return modelAliasMap(
      yield* decodeModelAliasList(response).pipe(
        Effect.mapError(
          () => new UsageLimitSourceError({ detail: "The hub returned unexpected model aliases." }),
        ),
      ),
    );
  });

  return {
    readAccounts,
    /** Waits for the plan reads that readAccounts started; for tests. */
    planReadsSettled: Effect.suspend(() =>
      Effect.forEach([...planReadFibers], Fiber.await, { discard: true }),
    ),
    routerAliasOf,
    modelAliases,
    consume,
    authFiles,
    keepWarmHolds,
    releaseKeepWarm,
    overrideUsageHold,
    restoreKeepWarm,
    nextPickReset,
    nextPick,
    codexCreditPolicy,
    accountSwitches,
    cacheExpiry,
    control,
    pin,
    unpin,
    pace,
    unpace,
    steer,
    unsteer,
    margin,
    subscriptionEnd,
  };
});

export type CliproxyApi = Effect.Success<typeof makeCliproxyApi>;
