import { ROUTER_WORK_QUOTA_PAUSE } from "@t3tools/contracts/claudeKeepWarm.fork";
import { EnvironmentId, RunId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ProviderFailureClass } from "@t3tools/contracts/orchestrationV2";
import { presentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
} from "@t3tools/shared/usageLimits";
import type { ReactNode } from "react";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";
import { UsageLimitRecoveryCard } from "./UsageLimitRecoveryCard";
import { makeRawThreadShell } from "../../test-fixtures";
import * as DateTime from "effect/DateTime";
type ButtonProps = { label: string; disabled?: boolean; onPress: () => void };

vi.mock("react-native", () => ({
  Linking: { openURL: vi.fn() },
  Pressable: ({ children, disabled, onPress }: ButtonProps & { children: ReactNode }) => (
    <button type="button" disabled={disabled} onClick={onPress}>
      {children}
    </button>
  ),
  View: ({ children }: { children: ReactNode }) => <div>{children}</div>,
}));
vi.mock("expo-clipboard", () => ({ setStringAsync: vi.fn() }));
vi.mock("../../components/ProviderIcon", () => ({ ProviderIcon: () => null }));
vi.mock("../../components/ui/AppText", () => ({
  AppText: ({ children }: { children: ReactNode }) => <span>{children}</span>,
}));
vi.mock("../../components/ui/Button", () => ({
  Button: ({ label, disabled, onPress }: ButtonProps) => (
    <button type="button" disabled={disabled} onClick={onPress}>
      {label}
    </button>
  ),
}));
vi.mock("../../lib/uuid", () => ({ uuidv4: () => "message-1" }));
vi.mock("../../state/session", () => ({ useEnvironmentScope: () => true }));
vi.mock("../../state/server", () => ({ serverEnvironment: { updateSettings: {} } }));
vi.mock("../../state/orchestration", () => ({
  orchestrationEnvironment: { claudeKeepWarmAction: { permissionAtom: () => null } },
}));
vi.mock("@effect/atom-react", () => ({ useAtomValue: () => true }));
vi.mock("../../state/threads", () => ({
  threadEnvironment: { updateMetadata: {}, startTurn: {} },
}));
vi.mock("../../state/use-atom-command", () => ({ useAtomCommand: () => vi.fn() }));

const DAY_MS = 24 * 60 * 60 * 1000;
const environmentId = EnvironmentId.make("env-1");

function failedThread(
  resetAt: string | null,
  lastErrorCode?: string,
  lastErrorClass: OrchestrationV2ProviderFailureClass = "usage_limit",
) {
  return presentThreadShell(
    environmentId,
    makeRawThreadShell({
      latestRunId: RunId.make("run-1"),
      status: "failed",
      updatedAt: DateTime.makeUnsafe(0),
      lastError:
        lastErrorCode === ROUTER_WORK_QUOTA_PAUSE
          ? "Quota admission deferred by the router."
          : null,
      lastErrorClass,
      lastErrorCode: lastErrorCode ?? null,
      usageLimitResetAt: resetAt,
    }),
  );
}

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
