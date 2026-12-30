import { ROUTER_WORK_QUOTA_PAUSE } from "@t3tools/contracts/claudeKeepWarm.fork";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";
import { DAY_MS, environmentId, failedThread } from "./UsageLimitRecoveryCard.fork.testkit";
import { UsageLimitRecoveryCard } from "./UsageLimitRecoveryCard";

describe("UsageLimitRecoveryCard", () => {
  it("shows Run now only until the router reset", () => {
    using _timers = { [Symbol.dispose]: () => vi.useRealTimers() };
    vi.useFakeTimers({ now: 0 });
    const container = document.createElement("div");
    const root = createRoot(container);
    using _root = { [Symbol.dispose]: () => act(() => root.unmount()) };
    act(() =>
      root.render(
        <UsageLimitRecoveryCard
          environmentId={environmentId}
          thread={failedThread(new Date(DAY_MS).toISOString(), ROUTER_WORK_QUOTA_PAUSE)}
        />,
      ),
    );
    expect(container.textContent).toContain("Run now");
    act(() => vi.advanceTimersByTime(DAY_MS + 1));
    expect(container.textContent).not.toContain("Run now");
  });
});
