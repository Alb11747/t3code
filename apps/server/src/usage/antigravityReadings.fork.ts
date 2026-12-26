import * as NodeOS from "node:os";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import {
  HttpQuotaAccount,
  type ServerProviderUsageLimits,
} from "@t3tools/contracts/providerUsageLimits";
import type { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { sortUsageWindows } from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as Request from "effect/http/HttpClientRequest";
import * as Response from "effect/http/HttpClientResponse";

import { ServerSettingsService } from "../serverSettings.ts";
import { quotaResponseText, UsageLimitSources } from "./UsageLimitSources.ts";
import { ANTIGRAVITY_USAGE_FRESH_MS } from "./antigravityUsageFreshness.fork.ts";

type Limits = ServerProviderUsageLimits;
type Result = Limits & { readonly cliEmail?: string | undefined };
const sender =
  "t3:" +
  (NodeOS.hostname()
    .toLowerCase()
    .replace(/[^a-z0-9_.-]/g, "-")
    .replace(/^[^a-z0-9]+/, "")
    .slice(0, 64) || "server");
const account = Schema.Struct({
  ...HttpQuotaAccount.fields,
  account_digest: Schema.optional(Schema.String),
  taken_at: HttpQuotaAccount.fields.readAt,
});
const decode = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      version: Schema.Literal(1),
      accounts: Schema.Array(account),
    }),
  ),
);

// Keep native IDs and labels stable when a reading moves between the CLI and the router.
const buckets = [
  ["gemini-5h", "gemini", "5h", "Session"],
  ["gemini-weekly", "gemini", "7d", "Weekly"],
  ["3p-5h", "claude_gpt", "5h", "Claude and GPT session"],
  ["3p-weekly", "claude_gpt", "7d", "Claude and GPT weekly"],
] as const;

function reading(row: typeof account.Type): Limits | undefined {
  const windows: Array<Limits["windows"][number]> = [];
  for (const w of row.windows) {
    const match = buckets.find(([, bucket, duration]) => w.id === bucket + "-" + duration);
    if (!match || windows.some((prior) => prior.id === match[0])) return;
    const [id, , duration, label] = match;
    windows.push({ ...w, id, label, windowDurationMins: duration === "5h" ? 300 : 10080 });
  }
  if (!row.taken_at || !windows.length) return;
  return {
    checkedAt: row.taken_at,
    windows: sortUsageWindows(ProviderDriverKind.make("antigravity"), windows),
  };
}

export function makeReadings(
  digest: Digest.Digest["Service"],
  http: HttpClient.HttpClient,
  ids: Effect.Effect<readonly UsageLimitSourceId[]>,
  hub: UsageLimitSources["Service"]["hub"],
) {
  const matching = Effect.fn("AntigravityReadings.matching")(function* (
    email: string,
    limits?: Limits,
  ) {
    const account_digest = yield* digest.digestHex(
      Digest.sha256,
      new TextEncoder().encode(email.trim().toLowerCase()),
    );
    const windows = limits?.windows.flatMap(({ id, usedPercent, resetsAt }) => {
      const match = buckets.find(([native]) => native === id);
      // The router reads whole seconds, and any later reset time counts as a change there.
      const resets_at = resetsAt?.replace(/\.\d+/, "");
      return match
        ? [{ bucket: match[1], window: match[2], used_percent: usedPercent, resets_at }]
        : [];
    });
    if (
      limits &&
      (!windows?.length ||
        windows.length !== limits.windows.length ||
        new Set(limits.windows.map((w) => w.id)).size !== windows.length)
    )
      return [];
    return yield* Effect.forEach(
      yield* ids,
      (id) =>
        Effect.gen(function* () {
          const config = yield* hub(id);
          if (!config) return;
          const url = URL.parse(config.url);
          if (!url || url.username || url.password || !/^https?:$/.test(url.protocol)) return;
          const base =
            url.origin +
            url.pathname.replace(/(\/management\.html)?\/*$/i, "") +
            "/v0/management/control/quota/";
          const auth = Request.setHeader("Authorization", "Bearer " + config.managementKey);
          const feed = yield* http
            .execute(auth(Request.get(base + "t3")))
            .pipe(
              Effect.flatMap(Response.filterStatusOk),
              Effect.flatMap(quotaResponseText),
              Effect.flatMap(decode),
            );
          const row = feed.accounts.find(
            (a) => a.providerInstanceId === "antigravity" && a.account_digest === account_digest,
          );
          if (!row) return;
          if (!limits) return reading(row);
          yield* http.execute(
            Request.post(base + "readings").pipe(
              auth,
              Request.bodyJsonUnsafe({
                provider: "antigravity",
                account_digest,
                taken_at: limits.checkedAt,
                sender,
                windows,
              }),
            ),
          );
        }).pipe(
          Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
          Effect.timeout(limits ? 3000 : 1000),
          Effect.orElseSucceed(() => undefined),
        ),
      { concurrency: "unbounded" },
    );
  });

  const recent = Effect.fn("AntigravityReadings.recent")(function* (
    email: string,
    maxAgeMs: number,
  ) {
    const rows = yield* matching(email).pipe(
      Effect.timeout(1200),
      Effect.orElseSucceed(() => []),
    );
    const now = yield* Clock.currentTimeMillis;
    let newest: Limits | undefined;
    for (const row of rows) {
      if (!row) continue;
      const age = now - Date.parse(row.checkedAt);
      if (
        age >= 0 &&
        age < maxAgeMs &&
        (!newest || Date.parse(row.checkedAt) > Date.parse(newest.checkedAt))
      )
        newest = row;
    }
    return newest;
  });
  const submit = (limits: Limits, email: string) =>
    matching(email, limits).pipe(
      Effect.timeout(3000),
      Effect.ignoreCause,
      Effect.forkDetach,
      Effect.asVoid,
    );
  return { recent, submit };
}

export class Readings extends Context.Service<Readings, ReturnType<typeof makeReadings>>()(
  "t3/usage/antigravityReadings.fork/Readings",
) {}

export const layer = Layer.effect(
  Readings,
  Effect.gen(function* () {
    const settings = yield* ServerSettingsService;
    const ids = settings.getSettings.pipe(
      Effect.map((s) => Object.keys(s.usageLimitSources) as UsageLimitSourceId[]),
      Effect.orElseSucceed(() => []),
    );
    return makeReadings(
      yield* Digest.Digest,
      yield* HttpClient.HttpClient,
      ids,
      (yield* UsageLimitSources).hub,
    );
  }),
);

export const sharedUsageProbe = Effect.fn("AntigravityReadings.wrap")(function* (usage: {
  accountEmail: Effect.Effect<string | undefined>;
  probe: Effect.Effect<Result>;
}) {
  const service = yield* Effect.serviceOption(Readings);
  return Effect.fn("AntigravityReadings.probe")(function* (
    shown: string | undefined,
    fresh: boolean,
  ) {
    if (Option.isNone(service)) return yield* usage.probe;
    const email = yield* usage.accountEmail;
    if (!email?.trim()) return yield* usage.probe;
    const shared = yield* service.value.recent(email, fresh ? ANTIGRAVITY_USAGE_FRESH_MS : 300_000);
    if (
      shared &&
      (!shown || Date.parse(shared.checkedAt) > Date.parse(shown)) &&
      (yield* usage.accountEmail) === email
    )
      return { ...shared, cliEmail: email };
    const result = yield* usage.probe;
    if (result.cliEmail?.trim() && result.windows.length)
      yield* service.value.submit(result, result.cliEmail);
    return result;
  });
});
