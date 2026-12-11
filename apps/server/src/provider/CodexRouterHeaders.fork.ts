import { codexCustomEndpoint } from "./CodexProvider.ts";

/**
 * The quota-router headers a Codex thread's requests carry, as a sorted comma-joined key (null
 * for none): its funding header plus T3's per-run work marks. Codex fixes provider headers while
 * a native thread is loaded, so a changed key unloads and resumes the thread.
 */
export type CodexRouterHeaderKey = string | null;

const ALLOW_CREDITS = "X-T3-Allow-Credits";
const PLAN_ONLY = "X-T3-Plan-Only";
const ROUTER_DELEGATE = "X-T3-Router-Delegate";
const ROUTER_WORKER = "X-T3-Router-Worker";
// Only funding and work marks form the key; the account-choice headers ride along uncompared, so a
// choice change applies at the thread's next natural load and never unloads a running thread.
const KEY_HEADERS = new Set([ALLOW_CREDITS, PLAN_ONLY, ROUTER_DELEGATE, ROUTER_WORKER]);
const ROUTER_HEADER = /\.http_headers\.(X-T3-[A-Za-z-]+)$/;

export function codexRouterHeaderKey(
  policy:
    | {
        readonly planUsageOnly?: boolean | undefined;
        readonly allowCodexCredits?: boolean | undefined;
        readonly routerDelegate?: boolean | undefined;
        readonly routerWorker?: boolean | undefined;
      }
    | undefined,
  hub = true,
): CodexRouterHeaderKey {
  const headers = [
    ...(policy?.planUsageOnly ? [PLAN_ONLY] : policy?.allowCodexCredits ? [ALLOW_CREDITS] : []),
    ...(hub && policy?.routerDelegate ? [ROUTER_DELEGATE] : []),
    ...(hub && policy?.routerWorker ? [ROUTER_WORKER] : []),
  ];
  return headers.length === 0 ? null : headers.toSorted().join(",");
}

export const codexKeyAllowsCredits = (key: CodexRouterHeaderKey | undefined) =>
  key?.split(",").includes(ALLOW_CREDITS) === true;

const fundingHeaders = (key: CodexRouterHeaderKey) =>
  (key ?? "")
    .split(",")
    .filter((header) => header === ALLOW_CREDITS || header === PLAN_ONLY)
    .join(",");

/**
 * Whether two keys send the same funding headers and differ only in T3's router work marks.
 * Only funding protects money; a stale work mark only misclassifies requests for the router.
 */
export const codexKeysDifferOnlyInMarks = (a: CodexRouterHeaderKey, b: CodexRouterHeaderKey) =>
  a !== b && fundingHeaders(a) === fundingHeaders(b);

/**
 * Thread config overrides that send `key`'s headers plus `extra` name/value pairs (the thread's
 * account choice); undefined off a custom endpoint or with nothing to send.
 */
export function codexRouterHeadersConfig(
  config: Readonly<Record<string, unknown>>,
  key: CodexRouterHeaderKey,
  extra: ReadonlyArray<readonly [string, string]> = [],
) {
  if (codexCustomEndpoint(config) === undefined) return undefined;
  const marks = key === null ? [] : key.split(",");
  const headers: Array<readonly [string, string]> = [
    ...marks.map((header) => [header, "1"] as const),
    ...extra,
  ];
  if (headers.length === 0) return undefined;
  const selected = config.model_provider;
  if (typeof selected === "string" && selected !== "openai") {
    return Object.fromEntries(
      headers.map(([header, value]) => [
        `model_providers.${selected}.http_headers.${header}`,
        value,
      ]),
    );
  }
  // Codex reserves its built-in provider ID; represent the custom base URL under a session override.
  // The name follows the key only, so a choice change never renames the provider.
  if (typeof config.openai_base_url !== "string") return undefined;
  const name =
    marks.length === 0
      ? "t3-routed-openai"
      : `t3-${marks.map((header) => header.slice("X-T3-".length).toLowerCase()).join("-")}-openai`;
  return {
    model_provider: name,
    [`model_providers.${name}`]: {
      name: "OpenAI",
      base_url: config.openai_base_url,
      wire_api: "responses",
      requires_openai_auth: true,
      http_headers: Object.fromEntries(headers),
    },
  };
}

/** The header key a thread config built by `codexRouterHeadersConfig` sends. */
export function codexRouterHeaderKeyFromConfig(config: unknown): CodexRouterHeaderKey {
  if (config == null || typeof config !== "object") return null;
  const headers = new Set<string>();
  for (const key of Object.keys(config)) {
    const header = ROUTER_HEADER.exec(key)?.[1];
    if (header !== undefined && KEY_HEADERS.has(header)) headers.add(header);
  }
  const provider = Reflect.get(config, "model_provider");
  const synthetic =
    typeof provider === "string" && provider.startsWith("t3-")
      ? Reflect.get(config, `model_providers.${provider}`)
      : undefined;
  const syntheticHeaders =
    synthetic != null && typeof synthetic === "object"
      ? Reflect.get(synthetic, "http_headers")
      : undefined;
  if (syntheticHeaders != null && typeof syntheticHeaders === "object") {
    for (const header of Object.keys(syntheticHeaders))
      if (KEY_HEADERS.has(header)) headers.add(header);
  }
  return headers.size === 0 ? null : [...headers].toSorted().join(",");
}
