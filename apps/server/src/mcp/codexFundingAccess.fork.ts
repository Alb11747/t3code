import type { CodexFunding, CodexQuotaWait } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { ServerSettings } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";

interface FundingInput {
  readonly planUsageOnly?: boolean | undefined;
  readonly codexFunding?: CodexFunding | undefined;
  readonly codexQuotaWait?: CodexQuotaWait | undefined;
}

/**
 * Every tool that saves a Codex funding choice asks here first. The owner's permission is checked
 * when the choice is saved, not at each later turn or task run.
 */
export const checkCodexFunding = Effect.fn("checkCodexFunding")(function* <R>(
  input: FundingInput | undefined,
  getSettings: Effect.Effect<ServerSettings, OrchestratorMcpFailure, R>,
) {
  const funding = input?.codexFunding;
  if (funding === undefined) return;
  // Agents fill in default values, so an `inherit` beside the flag must not quietly undo it.
  if (input?.planUsageOnly === true && funding !== "plan-only") {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `planUsageOnly: true contradicts codexFunding: "${funding}". Drop codexFunding to use only subscription quota, or drop planUsageOnly to use "${funding}".`,
    });
  }
  if (funding !== "allow-credits") return;
  if (!(yield* getSettings).agentsCanAllowCodexCredits) {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "The owner must allow agents to turn on paid Codex credits for a thread.",
    });
  }
});

/** A task that continues a thread runs on that thread's own funding, so these would do nothing. */
export const refuseBoundTaskFunding = (input: FundingInput) =>
  input.codexFunding === undefined && input.codexQuotaWait === undefined
    ? Effect.void
    : Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message:
            "This task continues a thread, which keeps its own codexFunding and codexQuotaWait. Set them there with t3_thread_configure, or unbind the task.",
        }),
      );
