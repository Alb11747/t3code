import { describe, expect, it } from "vite-plus/test";

import { resolveSubagentRowPresentation } from "./threadAgentsPresentation";

describe("resolveSubagentRowPresentation router waits", () => {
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
