import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

const row = Schema.Struct({
  low: Schema.Boolean,
  since: Schema.NullOr(Schema.String),
  clearedAt: Schema.optionalKey(Schema.NullOr(Schema.String)),
  reason: Schema.String,
  observedAt: Schema.NullOr(Schema.String),
  validUntil: Schema.NullOr(Schema.String),
  quality: Schema.Literals(["fresh", "uncertain"]),
});
const decode = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      version: Schema.Literal(2),
      revision: Schema.Number,
      updatedAt: Schema.String,
      nativeRestricted: Schema.Boolean,
      providers: Schema.Record(Schema.String, row),
    }),
  ),
);

// Compare normalized UTC strings to preserve the publisher's sub-millisecond precision.
// Date.parse alone accepts local dates and normalizes Feb 30.
function utc(value: string) {
  const match =
    /^(\d{4}-\d\d-\d\dT(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d)(?:\.(\d+))?(?:Z|\+00:00)$/.exec(value);
  if (!match) return;
  const time = Date.parse(value);
  if (
    !Number.isFinite(time) ||
    !DateTime.formatIso(DateTime.makeUnsafe(time)).startsWith(match[1]!)
  )
    return;
  return match[1] + "." + (match[2] ?? "").replace(/0+$/, "");
}

function validRow(r: typeof row.Type, updated: string) {
  if (r.low !== (r.since !== null)) return false;
  const since = r.since === null ? null : utc(r.since);
  const cleared = r.clearedAt == null ? null : utc(r.clearedAt);
  if (since === undefined || (since !== null && since > updated)) return false;
  if (cleared === undefined || (cleared !== null && (r.low || cleared > updated))) return false;
  const observed = r.observedAt === null ? null : utc(r.observedAt);
  const until = r.validUntil === null ? null : utc(r.validUntil);
  if (observed === undefined || until === undefined) return false;
  return (
    r.quality === "uncertain" ||
    (observed !== null && observed <= updated && until !== null && updated < until)
  );
}

function candidate(raw: string, now: string) {
  const value = Option.getOrUndefined(decode(raw));
  if (!value || !Number.isSafeInteger(value.revision) || value.revision <= 0) return;
  const updated = utc(value.updatedAt);
  const { codex, claude } = value.providers;
  if (
    updated === undefined ||
    updated > now ||
    Object.keys(value.providers).length !== 2 ||
    !codex ||
    !claude ||
    value.nativeRestricted !== (codex.low || claude.low) ||
    !validRow(codex, updated) ||
    !validRow(claude, updated)
  )
    return;
  return { revision: value.revision, codex, claude };
}

// The publisher persists both entry and exit. Expiry affects confidence only, even after restart.
export function readLow(primary: string, restart: string, now: number) {
  const at = utc(DateTime.formatIso(DateTime.makeUnsafe(now)))!;
  const a = candidate(primary, at);
  const b = candidate(restart, at);
  return a && (!b || a.revision >= b.revision) ? a : b;
}

const ban =
  "Start no new native subagents or forks (Codex spawn_agent, Claude Agent, Task or Workflow). Keep existing children. When delegation is needed and allowed, use durable T3 delegate_task with fresh context.";
export const clearNotice =
  "The low-mode native launch and checkpoint restrictions have cleared. All independent holds and permission rules still apply.";

export function lowStatus(state: ReturnType<typeof readLow>) {
  const affected = state
    ? [state.codex.low && "Codex", state.claude.low && "Claude"].filter(Boolean).join(" and ")
    : "Codex and Claude";
  if (!affected)
    return {
      restriction: undefined,
      cleared: !!(state?.codex.clearedAt || state?.claude.clearedAt),
    };
  const status = state
    ? "Low usage mode."
    : "Provider usage state unknown. Temporarily restricted.";
  return {
    restriction:
      status +
      " " +
      ban +
      " Leads on " +
      affected +
      " must checkpoint omitted work in the local handoff at the end of each turn. This replaces earlier low-mode notices only.",
    cleared: false,
  };
}

// Presentation only. Never consult delivery history for authorization.
export function lowAnnouncements() {
  const shown = new Map<string, { turn: string; text: string }>();
  return (id: string, turn: string, status: ReturnType<typeof lowStatus>) => {
    const previous = shown.get(id);
    const text = status.restriction ?? (previous || status.cleared ? clearNotice : undefined);
    if (!text || (text === previous?.text && (previous.turn === turn || text === clearNotice)))
      return;
    shown.delete(id);
    shown.set(id, { turn, text });
    if (shown.size > 1000) shown.delete(shown.keys().next().value!);
    return text;
  };
}

export const claudeLaunch = /^(Agent|Task|Workflow)$/;

export const providerLow = Effect.fnUntraced(function* (fs: FileSystem.FileSystem) {
  const enabled = (yield* HostProcess.Environment).T3_PROVIDER_LOW_V2 === "1";
  const base = (yield* HostProcess.HomeDirectory) + "/Local/Agents/State/provider-low-v2";
  const read = (suffix: string) =>
    fs.readFileString(base + suffix).pipe(Effect.orElseSucceed(() => ""));
  const status = Effect.gen(function* () {
    const primary = yield* read(".json");
    const restart = yield* read(".restart.json");
    return lowStatus(readLow(primary, restart, yield* Clock.currentTimeMillis));
  });
  const restriction = enabled ? status.pipe(Effect.map((s) => s.restriction)) : Effect.undefined;
  const announce = lowAnnouncements();
  return {
    enabled,
    status,
    announce,
    restriction,
    forkDenial: (agent: boolean | undefined) => (agent ? restriction : Effect.undefined),
    notice: (id: string, turn: string) =>
      enabled ? status.pipe(Effect.map((s) => announce(id, turn, s))) : Effect.undefined,
  };
});
