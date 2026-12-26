import { describe, expect, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { ProjectId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import { implicitCodexFallback } from "./CodexImplicitModelSwap.fork.ts";

const codex = ProviderInstanceId.make("codex");
const claude = ProviderInstanceId.make("claude");
const provider = (instanceId: ProviderInstanceId, driver: string) =>
  ({
    instanceId,
    driver,
    displayName: driver,
    enabled: true,
    installed: true,
    status: "ready",
    auth: { status: "authenticated" },
    models: [],
  }) as unknown as ServerProvider;
const settings = (paused = false) => ({
  ...DEFAULT_SERVER_SETTINGS,
  codexPaused: paused,
  providerInstances: {
    ...DEFAULT_SERVER_SETTINGS.providerInstances,
    [claude]: { driver: "claudeAgent", enabled: true },
  },
  fallbackModelSelection: { instanceId: claude, model: "sonnet" },
});
const check = (status: "limited" | "unknown" | "available") =>
  Effect.provideService(ThreadUsage.ThreadUsageCheck, {
    changes: Stream.never,
    refreshCodexCreditPolicies: Effect.void,
    check: () => Effect.succeed(status === "limited" ? { status, resetAt: null } : { status }),
  });

describe("implicit Codex fallback", () => {
  const input = (paused = false) => ({
    projectId: ProjectId.make("project"),
    cwd: "/workspace",
    modelSelection: { instanceId: codex, model: "gpt-5" },
    settings: settings(paused),
    providers: [provider(codex, "codex"), provider(claude, "claudeAgent")],
  });

  it.effect("starts on the fallback only when Codex is limited for the workspace", () =>
    Effect.gen(function* () {
      expect(yield* implicitCodexFallback(input()).pipe(check("limited"))).toMatchObject({
        selection: { instanceId: claude },
      });
      // Unknown or failed checks keep Codex; its own admission decides.
      expect(yield* implicitCodexFallback(input()).pipe(check("unknown"))).toBeUndefined();
      expect(yield* implicitCodexFallback(input()).pipe(check("available"))).toBeUndefined();
      // A paused Codex holds visibly instead of swapping.
      expect(yield* implicitCodexFallback(input(true)).pipe(check("limited"))).toBeUndefined();
    }),
  );

  it.effect("previews credits only while the credit block is off", () =>
    Effect.gen(function* () {
      const seen: unknown[] = [];
      const preview = (
        codexCreditBlockDisabled: boolean,
        codexFunding?: "inherit" | "plan-only" | "allow-credits",
      ) =>
        implicitCodexFallback({
          ...input(),
          settings: { ...settings(), codexPlanUsageOnly: false, codexCreditBlockDisabled },
          thread: { codexFunding, planUsageOnly: true },
        }).pipe(
          Effect.provideService(ThreadUsage.ThreadUsageCheck, {
            changes: Stream.never,
            refreshCodexCreditPolicies: Effect.void,
            check: ({ planUsageOnly, allowCodexCredits }) =>
              Effect.sync(() => {
                seen.push({ planUsageOnly, allowCodexCredits });
                return { status: "available" as const };
              }),
          }),
        );
      yield* preview(false);
      yield* preview(false, "plan-only");
      yield* preview(false, "allow-credits");
      yield* preview(false, "inherit");
      yield* preview(true);
      yield* preview(true, "plan-only");
      expect(seen).toEqual([
        { planUsageOnly: true, allowCodexCredits: undefined },
        { planUsageOnly: true, allowCodexCredits: undefined },
        { planUsageOnly: false, allowCodexCredits: undefined },
        { planUsageOnly: false, allowCodexCredits: undefined },
        { planUsageOnly: false, allowCodexCredits: true },
        { planUsageOnly: false, allowCodexCredits: true },
      ]);
    }),
  );
});
