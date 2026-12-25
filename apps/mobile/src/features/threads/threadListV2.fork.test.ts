import { presentThreadShell } from "@t3tools/client-runtime/state/models";
import { resolveThreadListStatus } from "@t3tools/client-runtime/state/thread-list";
import { EnvironmentId, EventId, RunId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";
import { makeRawThreadShell } from "../../test-fixtures";
const environmentId = EnvironmentId.make("environment-1");

describe("resolveThreadListStatus", () => {
  it("presents quota-held Codex runs as Waiting instead of Working", () => {
    const runId = RunId.make("held-codex-run");
    const raw = makeRawThreadShell({
      status: "waiting",
      activityRunStatus: "waiting",
      activeRunId: runId,
      latestRunId: runId,
    });
    const unheld = presentThreadShell(environmentId, raw);
    const held = presentThreadShell(environmentId, {
      ...raw,
      codexUsageHold: { token: EventId.make("quota-hold"), reason: "usage-limit", resetAt: null },
    });
    expect(resolveThreadListStatus(unheld)).toBe("working");
    expect(resolveThreadListStatus(held)).toBe("waiting");
  });
});
