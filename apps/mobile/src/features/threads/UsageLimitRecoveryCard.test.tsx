import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
} from "@t3tools/shared/usageLimits";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";
import { DAY_MS, environmentId, failedThread } from "./UsageLimitRecoveryCard.fork.testkit";
import { UsageLimitRecoveryCard } from "./UsageLimitRecoveryCard";

describe("UsageLimitRecoveryCard", () => {
  // Older servers report ChatGPT sharing limits as provider errors and may store a reset.
  it.each([
    [CHATGPT_USAGE_LIMIT_CODE, "usage_limit", null, ["Manage usage"]],
    [CHATGPT_WORKSPACE_USAGE_LIMIT_CODE, "usage_limit", null, ["Copy request for admin"]],
    [
      CHATGPT_USAGE_LIMIT_CODE,
      "usage_limit",
      new Date(DAY_MS).toISOString(),
      ["Manage usage", "Resume at reset", "Snooze until reset"],
    ],
  ] as const)(
    "shows one ChatGPT notice for %s (%s, reset %s)",
    (code, errorClass, resetAt, actions) => {
      using _timers = { [Symbol.dispose]: () => vi.useRealTimers() };
      vi.useFakeTimers({ now: 0 });
      const container = document.createElement("div");
      const root = createRoot(container);
      using _root = { [Symbol.dispose]: () => act(() => root.unmount()) };
      act(() =>
        root.render(
          <UsageLimitRecoveryCard
            thread={failedThread(resetAt, code, errorClass)}
            environmentId={environmentId}
          />,
        ),
      );
      expect(container.textContent).toContain("ChatGPT usage limit reached");
      expect(container.textContent).not.toContain("did not report a reset time");
      expect([...container.querySelectorAll("button")].map((button) => button.textContent)).toEqual(
        actions,
      );
    },
  );
});
