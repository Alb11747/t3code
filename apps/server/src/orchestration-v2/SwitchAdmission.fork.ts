import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

// Only the original structured response can supply scope. Adapter-normalized usage_limit
// includes overload retries and successful compactions, neither of which is evidence.
const refusal = Schema.decodeUnknownOption(
  Schema.Struct({
    type: Schema.optional(Schema.String),
    error: Schema.Struct({
      type: Schema.String,
      switch_scope: Schema.Literal("all_eligible"),
      switch_reason: Schema.Literal("subscription_quota"),
      retry_at: Schema.String,
      resets_at: Schema.optional(Schema.Number),
      request_id: Schema.String,
    }),
  }),
);
const admission = Schema.decodeUnknownOption(
  Schema.Struct({
    capable: Schema.Literal(true),
    tripped: Schema.Literal(false),
    fresh_headroom: Schema.Boolean,
    generation: Schema.String,
    revision: Schema.String,
    expires_at: Schema.String,
  }),
);
const opaque = /^[A-Za-z0-9._-]{1,128}$/u;
interface Evidence {
  provider: "codex" | "claude";
  origin: "final-root" | "overload" | "compaction" | "nested" | "recovered" | "unknown";
  expectedRequestId: string;
  firstDeniedAt: number;
  now: number;
  expectedSwitchMs: number;
}
export function routeRefusal(raw: unknown, input: Evidence) {
  if (input.origin !== "final-root") return;
  const data = Option.getOrUndefined(refusal(raw));
  if (!data || !input.expectedRequestId || data.error.request_id !== input.expectedRequestId)
    return;
  const e = data.error;
  if (
    input.provider === "claude"
      ? data.type !== "error" || e.type !== "rate_limit_error"
      : e.type !== "usage_limit_reached" || data.type !== undefined
  )
    return;
  const retry = Date.parse(e.retry_at);
  if (!e.retry_at.endsWith("Z") || (e.resets_at !== undefined && e.resets_at * 1000 !== retry))
    return;
  if (!(
    input.firstDeniedAt > 0 &&
    input.firstDeniedAt <= input.now &&
    input.expectedSwitchMs >= 0 &&
    retry > input.firstDeniedAt + 10 * 60_000 &&
    retry > input.now + input.expectedSwitchMs
  ))
    return;
  return { id: e.request_id, reason: e.switch_reason, retry };
}

export interface StrictMove {
  move: string;
  turn: string;
  epoch: string;
  generation: string;
}
export function strictHeaders(move: StrictMove, raw: unknown, now: number, ongoing = false) {
  const proof = Option.getOrUndefined(admission(raw));
  if (
    !proof ||
    (!ongoing && !proof.fresh_headroom) ||
    !proof.revision.trim() ||
    proof.generation !== move.generation ||
    !proof.expires_at.endsWith("Z") ||
    !(Date.parse(proof.expires_at) > now) ||
    ![move.move, move.epoch, move.generation, move.turn].every((v) => opaque.test(v))
  )
    return;
  return {
    "X-T3-Switch-Version": "2",
    "X-T3-Switch-Move": move.move,
    "X-T3-Switch-Turn": move.turn,
    "X-T3-Switch-Epoch": move.epoch,
    "X-T3-Switch-Generation": move.generation,
    "X-T3-Plan-Only": "1",
  };
}

// Operator thresholds for automatic provider changes. A short-window exemption must be
// explicit. A stale meter is not a refusal and cannot select another provider.
export interface AccountRoom {
  provider: "codex" | "claude";
  owner: string;
  observedAt: number;
  validUntil: number;
  weeklyBp: number | null;
  shortBp: number | "not-applicable" | null;
  extraUsage?: "off" | "on" | "unknown";
}
export function accountRoom(
  meter: AccountRoom | null,
  owner: string,
  phase: "switch" | "new-turn",
  now: number,
) {
  if (
    !meter ||
    !owner ||
    meter.owner !== owner ||
    !(meter.observedAt > 0 && meter.observedAt <= now && now < meter.validUntil)
  )
    return "unknown";
  const claude = meter.provider === "claude";
  if (claude && meter.extraUsage !== "off") return "unknown";
  const short = meter.shortBp;
  const weekly = meter.weeklyBp;
  const valid = (n: unknown): n is number =>
    typeof n === "number" && Number.isInteger(n) && n >= 0 && n <= 10_000;
  if (!valid(weekly) || (!valid(short) && (claude || short !== "not-applicable"))) return "unknown";
  const minimum = phase === "switch" ? 1000 : 500;
  if (weekly < minimum || (typeof short === "number" && short < (claude ? 3 : 1) * minimum))
    return "low";
  return "available";
}

export function strictTurnDecision(
  current: ReturnType<typeof accountRoom>,
  alternate: ReturnType<typeof accountRoom>,
) {
  if (current === "available") return "continue";
  if (current === "low" && alternate === "available") return "revalidate-switch";
  return "hold";
}
