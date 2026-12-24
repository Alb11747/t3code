import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";

type LaunchConfig = Readonly<Record<string, unknown>>;
type ReadLaunchConfig = (cwd: string) => Effect.Effect<LaunchConfig | null>;

/** Reads the workspace config a Codex instance's sessions launch with, which names their route. */
export class CodexLaunchRoutes extends Context.Reference<{
  readonly register: (
    id: ProviderInstanceId,
    read: ReadLaunchConfig,
  ) => Effect.Effect<void, never, Scope.Scope>;
  /** `null` when the read failed, `undefined` when the instance registered none (managed Codex). */
  readonly read: (
    id: ProviderInstanceId,
    cwd: string,
  ) => Effect.Effect<LaunchConfig | null | undefined>;
}>("t3/CodexLaunchRoutes", {
  defaultValue: () => ({ register: () => Effect.void, read: () => Effect.undefined }),
}) {}

export const layer = Layer.sync(CodexLaunchRoutes, () => {
  const reads = new Map<ProviderInstanceId, ReadLaunchConfig>();
  return {
    register: Effect.fn("CodexLaunchRoutes.register")((id, read) =>
      Effect.acquireRelease(
        Effect.sync(() => {
          reads.set(id, read);
        }),
        () =>
          Effect.sync(() => {
            // A replacement may have registered before this instance closed.
            if (reads.get(id) === read) reads.delete(id);
          }),
      ),
    ),
    read: Effect.fn("CodexLaunchRoutes.read")((id, cwd) =>
      Effect.suspend(() => reads.get(id)?.(cwd) ?? Effect.undefined),
    ),
  };
});
