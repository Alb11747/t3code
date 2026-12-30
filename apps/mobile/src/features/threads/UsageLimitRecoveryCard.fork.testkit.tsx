import { ROUTER_WORK_QUOTA_PAUSE } from "@t3tools/contracts/claudeKeepWarm.fork";
import { EnvironmentId, RunId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ProviderFailureClass } from "@t3tools/contracts/orchestrationV2";
import { presentThreadShell } from "@t3tools/client-runtime/state/shell";
import type { ReactNode } from "react";
import { vi } from "vite-plus/test";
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

export const DAY_MS = 24 * 60 * 60 * 1000;
export const environmentId = EnvironmentId.make("env-1");

export function failedThread(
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
