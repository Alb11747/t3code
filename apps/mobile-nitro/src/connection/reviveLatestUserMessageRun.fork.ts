import type * as DateTime from "effect/DateTime";

/** Turns the dates of a cached row's `latestUserMessageRun` back into dates; false when malformed. */
export function reviveLatestUserMessageRun(
  run: unknown,
  reviveUtc: (value: unknown) => DateTime.Utc | null,
): boolean {
  if (run === undefined) return true;
  if (typeof run !== "object" || run === null) return false;
  const dates = run as { sentAt?: unknown; completedAt?: unknown };
  const sentAt = reviveUtc(dates.sentAt);
  const completedAt = dates.completedAt === null ? null : reviveUtc(dates.completedAt);
  if (sentAt === null || (completedAt === null && dates.completedAt !== null)) return false;
  dates.sentAt = sentAt;
  dates.completedAt = completedAt;
  return true;
}
