import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

/**
 * Fork: how long a timed FYI waits in the owner's inbox for a turn to start on its own. When the
 * earliest deadline passes with no turn, T3 starts one turn that delivers every pending FYI.
 * Questions, approvals and money (credits) are never timed: they keep their immediate delivery.
 */
const FlushMinutes = (fallback: number) =>
  Schema.Number.check(Schema.isFinite(), Schema.isBetween({ minimum: 0, maximum: 24 * 60 })).pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(fallback)),
  );

export const DEFAULT_FYI_FLUSH_DELAYS = { failureMinutes: 1, holdMinutes: 15 } as const;

export const FyiFlushDelays = Schema.Struct({
  /** Failure notices arrive in batches and usually need action soon. */
  failureMinutes: FlushMinutes(DEFAULT_FYI_FLUSH_DELAYS.failureMinutes),
  /** Hold, stall and usage notices resume on their own; a hold that ends first drops its notice. */
  holdMinutes: FlushMinutes(DEFAULT_FYI_FLUSH_DELAYS.holdMinutes),
});
export type FyiFlushDelays = typeof FyiFlushDelays.Type;

export type FyiFlushKind = "failure" | "hold";

/** The project's override replaces the whole global value, like other project-scoped settings. */
export function resolveFyiFlushDelayMs(
  settings: {
    readonly fyiFlushDelays: FyiFlushDelays;
    readonly projectSettingsOverrides: Readonly<
      Record<string, { readonly fyiFlushDelays?: FyiFlushDelays | undefined } | undefined>
    >;
  },
  projectId: string,
  kind: FyiFlushKind,
): number {
  const delays =
    settings.projectSettingsOverrides[projectId]?.fyiFlushDelays ?? settings.fyiFlushDelays;
  return Math.round((kind === "failure" ? delays.failureMinutes : delays.holdMinutes) * 60_000);
}
