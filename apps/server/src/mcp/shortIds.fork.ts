/**
 * Short IDs for every T3 ID kind the MCP tools take: an exact ID wins; 8+ hex digits name the ID
 * whose trailing token starts with them (several fail and list them); environments also take
 * their label. Fuzzy matching only adds a "did you mean" after a lookup fails, never resolves.
 */

/** Fewer hex digits would make collisions between a busy machine's IDs common. */
export const SHORT_ID_MIN_HEX = 8;
/** Enough to list an ambiguous short ID's candidates; a longer prefix narrows the rest. */
export const CANDIDATE_LIMIT = 10;
/** The largest edit distance a near-miss may have. Shorter inputs get less; see `nearMissLimit`. */
const NEAR_MISS_MAX_DISTANCE = 3;

export interface IdCandidate {
  readonly id: string;
  /** Environments: their label, which also resolves. */
  readonly label?: string | undefined;
  /** Shown with a suggestion, e.g. a thread's title. */
  readonly title?: string | undefined;
  readonly archived?: boolean | undefined;
}

export type ShortIdResolution<C extends IdCandidate> =
  | { readonly type: "exact"; readonly candidate: C }
  | { readonly type: "unique"; readonly candidate: C }
  | { readonly type: "ambiguous"; readonly candidates: ReadonlyArray<C> }
  | { readonly type: "none" };

export const decodeOnce = (text: string) => {
  try {
    return decodeURIComponent(text);
  } catch {
    return text;
  }
};

export const decodeFully = (text: string) => decodeOnce(decodeOnce(decodeOnce(text)));

/**
 * The lowercase prefix a short ID names, or null when the text is not one. Hyphens may stay in,
 * so a whole trailing UUID (`mcp:<uuid>`, a delegate's task UUID) or a copied part of one resolves.
 */
export const shortIdPrefix = (text: string): string | null =>
  /^[0-9a-f][0-9a-f-]*$/i.test(text) && text.replaceAll("-", "").length >= SHORT_ID_MIN_HEX
    ? text.toLowerCase()
    : null;

/** The UUID or hash an ID ends with, decoded and lowercase. */
export const trailingIdToken = (id: string): string =>
  decodeFully(id).toLowerCase().split(":").at(-1) ?? "";

export const trailingIdMatches = (address: string, storedId: string): boolean => {
  const prefix = shortIdPrefix(address);
  return prefix !== null && trailingIdToken(storedId).startsWith(prefix);
};

const sameLabel = (input: string, candidate: IdCandidate) =>
  candidate.label !== undefined &&
  candidate.label.trim().toLowerCase() === input.trim().toLowerCase();

/** Resolve an address against the IDs of one kind. Never fuzzy. */
export const resolveShortId = <C extends IdCandidate>(
  input: string,
  candidates: ReadonlyArray<C>,
): ShortIdResolution<C> => {
  const exact = candidates.find((candidate) => candidate.id === input);
  if (exact !== undefined) return { type: "exact", candidate: exact };
  const decoded = decodeFully(input);
  const respelled = candidates.filter((candidate) => candidate.id === decoded);
  const labelled = candidates.filter((candidate) => sameLabel(input, candidate));
  const prefixed = candidates.filter((candidate) => trailingIdMatches(input, candidate.id));
  const matches = [...new Set([...respelled, ...labelled, ...prefixed])];
  if (matches.length === 1) return { type: "unique", candidate: matches[0]! };
  if (matches.length > 1) return { type: "ambiguous", candidates: matches };
  return { type: "none" };
};

/** Short inputs get a smaller bound, so an 8-digit prefix is not "near" half the IDs. */
const nearMissLimit = (input: string) =>
  Math.min(NEAR_MISS_MAX_DISTANCE, Math.floor(input.length / 3));

/**
 * The edit-distance row of `a` against every prefix of `b`, cut off at `limit` (cells above it
 * are `limit + 1`). `row[b.length]` is the distance to `b`; smaller indexes are `b`'s prefixes.
 */
const distanceRow = (a: string, b: string, limit: number): ReadonlyArray<number> => {
  const over = limit + 1;
  let previous = Array.from({ length: b.length + 1 }, (_, j) => Math.min(j, over));
  for (let i = 1; i <= a.length; i++) {
    const current = [Math.min(i, over)];
    for (let j = 1; j <= b.length; j++) {
      const cost = a[i - 1] === b[j - 1] ? 0 : 1;
      current[j] = Math.min(over, previous[j]! + 1, current[j - 1]! + 1, previous[j - 1]! + cost);
    }
    previous = current;
  }
  return previous;
};

/**
 * How far `input` is from a candidate: from its whole ID, its trailing token, its label, or,
 * when `input` is a short ID, the start of its trailing token.
 */
const nearMissDistance = (input: string, candidate: IdCandidate, limit: number) => {
  const text = decodeFully(input).toLowerCase();
  const token = trailingIdToken(candidate.id);
  const targets = [decodeFully(candidate.id).toLowerCase(), token];
  if (candidate.label !== undefined) targets.push(candidate.label.trim().toLowerCase());
  let best = limit + 1;
  for (const target of targets) {
    if (Math.abs(target.length - text.length) > limit) continue;
    best = Math.min(best, distanceRow(text, target, limit)[target.length]!);
  }
  if (shortIdPrefix(input) !== null && token.length > text.length) {
    const row = distanceRow(text, token, limit);
    for (let j = Math.max(0, text.length - limit); j <= text.length + limit; j++) {
      if (j < row.length) best = Math.min(best, row[j]!);
    }
  }
  return best;
};

/** The one candidate close enough to be what `input` meant, or undefined. */
export const findNearMiss = <C extends IdCandidate>(
  input: string,
  candidates: ReadonlyArray<C>,
): C | undefined => {
  const limit = nearMissLimit(decodeFully(input));
  if (limit === 0) return undefined;
  // An address that names an ID as a short ID resolves; it is not a near miss of anything.
  if (candidates.some((candidate) => trailingIdMatches(input, candidate.id))) return undefined;
  let found: C | undefined;
  for (const candidate of candidates) {
    if (nearMissDistance(input, candidate, limit) > limit) continue;
    if (found !== undefined && found.id !== candidate.id) return undefined;
    found = candidate;
  }
  return found;
};

const quote = (text: string) => `\`${text.replaceAll("`", "'")}\``;

const describe = (candidate: IdCandidate) => {
  const notes = [
    candidate.label !== undefined && candidate.label !== "" ? candidate.label : undefined,
    candidate.title !== undefined && candidate.title !== "" ? `"${candidate.title}"` : undefined,
    candidate.archived === true ? "archived" : undefined,
  ].filter((note) => note !== undefined);
  return notes.length === 0 ? quote(candidate.id) : `${quote(candidate.id)} (${notes.join(", ")})`;
};

/** A failure message for a short ID that names more than one ID of a kind. */
export const ambiguousMessage = (
  input: string,
  noun: string,
  candidates: ReadonlyArray<IdCandidate>,
  line: (candidate: IdCandidate) => string = describe,
) => {
  const listed = candidates.slice(0, CANDIDATE_LIMIT).map((candidate) => `- ${line(candidate)}`);
  const more = candidates.length > CANDIDATE_LIMIT ? "\n- (more not listed)" : "";
  return `${quote(input)} matches more than one ${noun}. Pass one of these full IDs:\n${listed.join("\n")}${more}`;
};

/** The sentence a not-found failure gains when exactly one ID is a near miss. */
export const nearMissHint = (candidate: IdCandidate) => ` Did you mean ${describe(candidate)}?`;
