import {
  codexCreditBlockDisabledOf,
  resolveProjectProviderInstanceEnabled,
  type ServerSettings,
} from "@t3tools/contracts/settings";
import { isProviderAvailable, type ServerProvider } from "@t3tools/contracts/server";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { CodexFunding } from "@t3tools/contracts/orchestrationV2";
import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ThreadAccountChoice } from "@t3tools/contracts/threadAccount.fork";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import { codexThreadFunding } from "../usage/codexThreadFunding.fork.ts";
import { codexFundingPolicy, usesCodexPlanQuota } from "../usage/codexUsageAdmission.fork.ts";

/**
 * The first turn of a new thread on the implicit default model starts on the fallback model when
 * Codex is out for the workspace it will launch in, as the old client selector did. Only a
 * successful `limited` reading swaps; unknown or failed checks keep Codex, whose own admission
 * then holds or admits the turn. The caller decides only when the launch directory is known.
 */
export const implicitCodexFallback = Effect.fn("CodexImplicitModelSwap.fallback")(
  function* (input: {
    readonly projectId: ProjectId;
    readonly cwd: string;
    readonly modelSelection: ModelSelection;
    readonly settings: ServerSettings;
    readonly providers: readonly ServerProvider[];
    readonly thread?: {
      readonly codexFunding?: CodexFunding | undefined;
      readonly planUsageOnly?: boolean | undefined;
      /** A hub account pin decides which account's limit applies. */
      readonly accountChoice?: ThreadAccountChoice | null | undefined;
    };
  }) {
    const { settings, providers, modelSelection } = input;
    const fallback = settings.fallbackModelSelection;
    if (
      settings.codexPaused ||
      !fallback ||
      fallback.instanceId === modelSelection.instanceId ||
      providers.find((provider) => provider.instanceId === modelSelection.instanceId)?.driver !==
        "codex" ||
      !resolveProjectProviderInstanceEnabled(settings, input.projectId, fallback.instanceId)
    )
      return undefined;
    const candidate = providers.find((provider) => provider.instanceId === fallback.instanceId);
    if (
      !candidate?.enabled ||
      !candidate.installed ||
      candidate.auth.status === "unauthenticated" ||
      !isProviderAvailable(candidate)
    )
      return undefined;
    const { funding: threadFunding } = codexThreadFunding(input.thread ?? {});
    const funding = codexCreditBlockDisabledOf(settings)
      ? codexFundingPolicy(settings, { funding: threadFunding })
      : {
          planUsageOnly: usesCodexPlanQuota({
            funding: threadFunding,
            defaultPlanOnly: settings.codexPlanUsageOnly,
          }),
        };
    const usage = yield* ThreadUsage.ThreadUsageCheck;
    const reading = yield* usage
      .check({
        modelSelection,
        cwd: input.cwd,
        ...funding,
        accountChoice: input.thread?.accountChoice,
        refresh: false,
      })
      .pipe(Effect.timeoutOption("10 seconds"));
    if (reading._tag === "None" || reading.value.status !== "limited") return undefined;
    if (candidate.driver === "codex") {
      const alternative = yield* usage
        .check({ modelSelection: fallback, cwd: input.cwd, ...funding, refresh: false })
        .pipe(Effect.timeoutOption("10 seconds"));
      if (alternative._tag === "Some" && alternative.value.status === "limited") return undefined;
    } else if (
      exhaustedUsageWindow(candidate, yield* Clock.currentTimeMillis, fallback.model) !== undefined
    ) {
      return undefined;
    }
    return {
      selection: fallback,
      notice: `Codex is out of usage for this workspace, so this thread started on ${candidate.displayName ?? fallback.instanceId} (${fallback.model}).`,
    };
  },
);
