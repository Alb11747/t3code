import { presentThreadShell } from "@t3tools/client-runtime/state/models";
import { EnvironmentId, EventId, RunId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import { makeRawThreadShell } from "../../test-fixtures";
import { resolveThreadListV2Status } from "./threadListV2";
const environmentId = EnvironmentId.make("environment-1");

describe("resolveThreadListV2Status", () => {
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
    expect(resolveThreadListV2Status(unheld)).toBe("working");
    expect(resolveThreadListV2Status(held)).toBe("waiting");
  });
});
