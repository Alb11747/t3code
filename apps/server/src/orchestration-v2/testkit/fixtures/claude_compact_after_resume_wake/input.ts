import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as Duration from "effect/Duration";
import { CLAUDE_COMPACT_FIRST_PROMPT } from "../claude_compact_after_peer_turn/input.ts";
import type { OrchestratorFixtureInput } from "../shared.ts";

export function claudeCompactAfterResumeWakeInput(): OrchestratorFixtureInput {
  return {
    steps: [
      { type: "message", text: CLAUDE_COMPACT_FIRST_PROMPT },
      {
        type: "advance_clock",
        duration: Duration.minutes(DEFAULT_SERVER_SETTINGS.claudeIdleCloseMinutes),
        releasesProviderSession: true,
      },
      { type: "message", text: "/compact" },
    ],
  };
}
