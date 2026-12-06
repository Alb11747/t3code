import {
  threadAccountChoiceFor,
  type OrchestrationV2AppThread,
  type ServerProvider,
  type UsageLimitSourceId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { type CliproxyApi, type CliproxyHub } from "./cliproxyApi.ts";
import { accountPace, pacedUntil } from "./pacedSessions.fork.ts";
import { hubSourceOf } from "./ThreadAccountService.fork.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";

type ReadControl = (
  sourceId: UsageLimitSourceId,
  hub: CliproxyHub,
) => Effect.Effect<Effect.Success<ReturnType<CliproxyApi["control"]>> | null>;

interface CodexPacingOptions {
  readonly provider?: ServerProvider;
  readonly session?: string | undefined;
  readonly control?: ReadControl;
}

export class CodexPacing extends Context.Reference<{
  readonly resolve: (
    thread: OrchestrationV2AppThread,
    options?: CodexPacingOptions,
  ) => Effect.Effect<string | null>;
}>("t3/usage/CodexPacing", {
  defaultValue: () => ({ resolve: (thread) => Effect.succeed(thread.pacedUntil ?? null) }),
}) {}

export const layer = Layer.effect(
  CodexPacing,
  Effect.gen(function* () {
    const sources = yield* UsageLimitSources.UsageLimitSources;
    const providers = yield* ProviderRegistry.ProviderRegistry;
    const resolve = Effect.fn("CodexPacing.resolve")(function* (
      thread: OrchestrationV2AppThread,
      options?: CodexPacingOptions,
    ) {
      const paced = thread.paced;
      if (paced == null || thread.archivedAt !== null) return null;
      const nowIso = DateTime.formatIso(yield* DateTime.now);
      const current = thread.pacedUntil ?? null;
      const kept = current !== null && current > nowIso ? current : null;
      return yield* Effect.gen(function* () {
        const { instanceId, model } = thread.modelSelection;
        const provider =
          options?.provider ??
          (yield* providers.getProviders).find((item) => item.instanceId === instanceId);
        if (provider === undefined) return kept;
        if (provider.driver !== "codex") return null;
        const sourceId = hubSourceOf(provider, yield* sources.current)?.id;
        if (sourceId === undefined) return kept;
        const hub = yield* sources.hub(sourceId);
        if (hub === null) return kept;
        const saved = threadAccountChoiceFor(thread.accountChoice, instanceId);
        const choice = saved?.sourceId === sourceId ? saved : null;
        const control = yield* options?.control?.(sourceId, hub) ?? sources.control(sourceId, hub);
        if (control === null) return kept;
        const session = options?.session;
        const pick =
          choice == null
            ? yield* sources.nextPick(hub, {
                provider: "codex",
                model,
                ...(session ? { session } : {}),
              })
            : null;
        const account = choice
          ? (yield* sources.routerAlias(sourceId))(choice.account)
          : (pick?.current ?? pick?.owner ?? pick?.account ?? null);
        return account === null
          ? kept
          : pacedUntil(accountPace(control.accounts, account), paced.windows, nowIso);
      }).pipe(
        Effect.timeout("5 seconds"),
        Effect.catch((cause) =>
          Effect.logWarning("Could not check a Codex thread's pacing.", {
            threadId: thread.id,
            cause,
          }).pipe(Effect.as(kept)),
        ),
      );
    });
    return { resolve };
  }),
);
