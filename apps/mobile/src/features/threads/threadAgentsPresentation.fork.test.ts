import { subagentRowWaitLabel } from "@t3tools/client-runtime/state/claudeKeepWarm";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import { resolveSubagentRowPresentation } from "./threadAgentsPresentation";

describe("resolveSubagentRowPresentation router waits", () => {
  it("keeps the running tone and timer when only a descendant is held", () => {
    const id = ThreadId.make("active");
    const agent = {
      title: null,
      prompt: "Audit",
      status: "running" as const,
      result: null,
      childThreadId: id,
    };
    const waits = new Map([
      [id, { viaSubagent: true, wait: { kind: "stalled" as const, reason: null } }],
    ]);
    const row = resolveSubagentRowPresentation(
      agent,
      false,
      undefined,
      subagentRowWaitLabel(agent, waits),
    );
    expect(row.tone).toBe("working");
    expect(row.statusLabel).toBe("Subagent waiting");
    expect(subagentRowWaitLabel(agent, waits, undefined, { kind: "queued" })).toBe("Queued");
  });

  it("shows a held subagent with the stalled tone", () => {
    const row = resolveSubagentRowPresentation(
      {
        title: null,
        prompt: "Audit the timestamps",
        status: "pending",
        result: null,
        childThreadId: "thread-child" as never,
      },
      false,
      undefined,
      "Held",
    );
    expect(row.tone).toBe("stalled");
    expect(row.statusLabel).toBe("Held");
    expect(row.live).toBe(true);
  });
});
