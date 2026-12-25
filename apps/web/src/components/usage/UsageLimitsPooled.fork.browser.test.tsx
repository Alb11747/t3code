import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import { CHATGPT_USAGE_URL } from "@t3tools/shared/usageLimits";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { render } from "../../../test/render";
import { __setClientSettingsForTests, getClientSettings } from "../../hooks/useSettings";
import { UsageLimitsPooled } from "./UsageLimitsPooled";

const refresh = vi.hoisted(() => vi.fn());
vi.mock("../../state/use-atom-command", () => ({ useAtomCommand: () => refresh }));
vi.mock("../../state/server", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../state/server")>();
  return {
    ...actual,
    serverEnvironment: {
      ...actual.serverEnvironment,
      refreshHttpQuota: { permissionAtom: () => Atom.make(true) },
    },
  };
});

vi.mock("../../state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../state/session")>()),
  useEnvironmentScope: () => true,
  readEnvironmentScope: () => true,
}));

const checkedAt = "2026-10-25T16:00:00.000Z";

function managedChatGpt(instanceId: string, displayName: string): ServerProvider {
  return {
    instanceId: ProviderInstanceId.make(instanceId),
    driver: ProviderDriverKind.make("codex"),
    displayName,
    enabled: true,
    installed: true,
    version: "0.164.0",
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt,
    models: [],
    slashCommands: [],
    skills: [],
    usageLimits: {
      checkedAt,
      windows: [],
      unavailable: { reason: "unsupported", message: "Track usage in ChatGPT." },
      externalUsage: { label: "ChatGPT usage", url: CHATGPT_USAGE_URL },
    },
  };
}

describe("UsageLimitsPooled next refill", () => {
  it("skips elapsed resets while waiting for refreshed account data", async () => {
    function account(instanceId: string, usedPercent: number, resetsAt: string): ServerProvider {
      return {
        ...managedChatGpt(instanceId, instanceId),
        usageLimits: {
          checkedAt,
          windows: [{ id: "weekly", label: "Weekly", kind: "weekly", usedPercent, resetsAt }],
        },
      };
    }
    const presentations = new Map([
      [
        EnvironmentId.make("desk"),
        {
          entry: { target: { label: "Desk" } },
          serverConfig: {
            providers: [
              account("Work", 20, "2026-10-25T17:00:00.000Z"),
              account("Personal", 60, "2026-10-25T18:00:00.000Z"),
            ],
          },
        },
      ],
    ]);
    await using screen = await render(
      <UsageLimitsPooled presentations={presentations} now={Date.parse("2026-10-25T17:30:00Z")} />,
    );
    await expect.element(screen.getByText("↻ +30%", { exact: true })).toBeVisible();
    await expect.element(screen.getByText("↻ +30% in 30m")).toBeVisible();

    await screen.rerender(
      <UsageLimitsPooled presentations={presentations} now={Date.parse("2026-10-25T18:00:00Z")} />,
    );
    await expect.element(screen.getByText(/^↻ \+\d+%$/)).not.toBeInTheDocument();
  });
});

it("lists HTTP quota windows and shows the cooldown after a manual refresh", async () => {
  refresh
    .mockReset()
    .mockResolvedValue(
      AsyncResult.success({ outcome: "rate-limited", retryAt: "2099-01-01T00:00:00.000Z" }),
    );
  const environmentId = EnvironmentId.make("desk");
  const sourceId = UsageLimitSourceId.make("quota");
  const source: UsageLimitSourceSnapshot = {
    id: sourceId,
    kind: "http",
    label: "Antigravity",
    checkedAt,
    accounts: [],
    quotaAccounts: [
      {
        id: "agy-owner",
        label: "Antigravity owner",
        refreshable: true,
        windows: [
          { id: "gemini-7d", kind: "weekly", label: "Gemini · Weekly", usedPercent: 77 },
          { id: "gemini-5h", kind: "session", label: "Gemini · Five hour", usedPercent: 40 },
          {
            id: "claude_gpt-7d",
            kind: "weekly",
            label: "Claude and GPT · Weekly",
            usedPercent: 51,
          },
        ],
      },
    ],
  };
  const presentations = new Map([
    [
      environmentId,
      {
        entry: { target: { label: "Desk" } },
        serverConfig: { providers: [], usageLimitSources: [source] },
      },
    ],
  ]);
  await using screen = await render(
    <UsageLimitsPooled presentations={presentations} now={Date.parse(checkedAt)} />,
  );
  await expect.element(screen.getByText("Gemini · Weekly")).toBeVisible();
  await expect.element(screen.getByText("23% left")).toBeVisible();
  await expect.element(screen.getByText("60% left")).toBeVisible();
  await expect.element(screen.getByText("49% left")).toBeVisible();
  const button = screen.getByRole("button", { name: "Refresh" });
  await button.click();
  expect(refresh).toHaveBeenCalledExactlyOnceWith({
    environmentId,
    input: { sourceId, accountId: "agy-owner" },
  });
  await expect.element(button).toBeDisabled();
  await expect.element(screen.getByText(/^Refresh available in /)).toBeVisible();
});

it("names the account of each Ultra session cap", async () => {
  const ultra = (name: string, usedPercent: number): ServerProvider => ({
    ...managedChatGpt(name, name),
    driver: ProviderDriverKind.make("claudeAgent"),
    auth: { status: "authenticated", email: `${name}@example.com`, label: "Claude Max 20x" },
    usageLimits: {
      checkedAt,
      windows: [
        {
          id: "five_hour",
          label: "Session",
          kind: "session",
          usedPercent,
          resetsAt: "2026-10-25T18:00:00.000Z",
        },
      ],
    },
  });
  const presentations = new Map([
    [
      EnvironmentId.make("desk"),
      {
        entry: { target: { label: "Desk" } },
        serverConfig: { providers: [ultra("Work", 30), ultra("Personal", 50)] },
      },
    ],
  ]);
  await using screen = await render(
    <UsageLimitsPooled presentations={presentations} now={Date.parse(checkedAt)} />,
  );
  expect(screen.getByText("Session", { exact: true }).elements()).toHaveLength(2);
  await expect
    .element(screen.getByRole("button", { name: /^Work: 70% left/ }))
    .toMatchTextContent("Work");
  await expect
    .element(screen.getByRole("button", { name: /^Personal: 50% left/ }))
    .toMatchTextContent("Personal");
  // The cap refills only its own account, never the pool.
  await screen.getByRole("button", { name: /^Work: 70% left/ }).click();
  const card = page.getByRole("dialog");
  await expect.element(card.getByText("70%", { exact: true })).toBeVisible();
  expect(card.getByText(/of pool/).elements()).toHaveLength(0);
});

it("keeps HTTP quota windows that share a label and follows Show usage consumed", async () => {
  const source: UsageLimitSourceSnapshot = {
    id: UsageLimitSourceId.make("quota"),
    kind: "http",
    label: "Antigravity",
    checkedAt,
    accounts: [],
    quotaAccounts: [
      {
        id: "agy-owner",
        label: "Antigravity owner",
        refreshable: false,
        windows: [
          { id: "gemini-5h", kind: "session", label: "Gemini · Window", usedPercent: 20 },
          { id: "pro-7d", kind: "weekly", label: "Gemini · Window", usedPercent: 10 },
          { id: "flash-7d", kind: "weekly", label: "Gemini · Window", usedPercent: 70 },
        ],
      },
    ],
  };
  const codex: ServerProvider = {
    ...managedChatGpt("codex", "Codex"),
    usageLimits: {
      checkedAt,
      windows: [{ id: "weekly", label: "Weekly", kind: "weekly", usedPercent: 35 }],
    },
  };
  const presentations = new Map([
    [
      EnvironmentId.make("desk"),
      {
        entry: { target: { label: "Desk" } },
        serverConfig: { providers: [codex], usageLimitSources: [source] },
      },
    ],
  ]);
  const previous = getClientSettings();
  try {
    for (const [usageLimitsShowUsed, account, windows] of [
      [false, "Codex: 65% left", ["80% left", "90% left", "30% left"]],
      [true, "Codex: 35% used", ["20% used", "10% used", "70% used"]],
    ] as const) {
      __setClientSettingsForTests({ ...previous, usageLimitsShowUsed });
      await using screen = await render(
        <UsageLimitsPooled presentations={presentations} now={Date.parse(checkedAt)} />,
      );
      await expect.element(screen.getByRole("button", { name: account })).toBeVisible();
      for (const text of windows) await expect.element(screen.getByText(text)).toBeVisible();
    }
  } finally {
    __setClientSettingsForTests(previous);
  }
});

it("sizes slices by plan and shows a cancelled account's plan end, credits and saved reset", async () => {
  const hubAccount = (name: string, plan: string, resetsAt: string) => ({
    id: name,
    driver: ProviderDriverKind.make("codex"),
    email: `${name}@example.com`,
    plan,
    routerAlias: name,
    usageLimits: {
      checkedAt,
      windows: [
        { id: "weekly", label: "Weekly", kind: "weekly" as const, usedPercent: 40, resetsAt },
      ],
      usageCredits: { hasCredits: true, unlimited: false, balance: 1234.5 },
    },
  });
  const source: UsageLimitSourceSnapshot = {
    id: UsageLimitSourceId.make("hub"),
    kind: "cliproxy",
    label: "Hub",
    checkedAt,
    accounts: [
      {
        ...hubAccount("ending", "ChatGPT Pro 200 Subscription", "2026-10-28T16:00:00.000Z"),
        subscriptionEndsAt: "2026-10-26T16:00:00.000Z",
      },
      hubAccount("renewing", "ChatGPT Pro 100 Subscription", "2026-10-29T16:00:00.000Z"),
    ],
    codexCreditPolicy: {
      enabled: true,
      revision: "1",
      expected_resets: [],
      primed_resets: [
        {
          account: "ending",
          source: "ready",
          expires_at: "2026-10-26T01:00:00.000Z",
          claims_remaining: 1,
        },
        {
          account: "ending",
          source: "expired",
          expires_at: "2026-10-25T01:00:00.000Z",
          claims_remaining: 1,
        },
      ],
    },
  };
  const presentations = new Map([
    [
      EnvironmentId.make("desk"),
      {
        entry: { target: { label: "Desk" } },
        serverConfig: { providers: [], usageLimitSources: [source] },
      },
    ],
  ]);
  await using screen = await render(
    <div style={{ width: 1000 }}>
      <UsageLimitsPooled presentations={presentations} now={Date.parse(checkedAt)} />
    </div>,
  );
  const ending = screen.getByRole("button", { name: /60% left, ends in 1d/ });
  const renewing = screen.getByRole("button", { name: /60% left, resets in 4d/ });
  await expect.element(ending).toBeVisible();
  const width = (slice: typeof ending) => slice.element().getBoundingClientRect().width;
  // Pro 200 counts four times Pro 100.
  expect(width(ending) / width(renewing)).toBeCloseTo(4, 1);

  await ending.click();
  const card = page.getByRole("dialog");
  await expect.element(card.getByText("Plan ends", { exact: true })).toBeVisible();
  await expect.element(card.getByText("Ends", { exact: true })).toBeVisible();
  await expect.element(card.getByText("1,234.5", { exact: true })).toBeVisible();
  await expect.element(card.getByText(/^Reset primed until Oct 25/)).toBeVisible();
  expect(card.getByText(/^Reset primed/).elements()).toHaveLength(1);
  expect(card.getByText("Resets", { exact: true }).elements()).toHaveLength(0);
  expect(card.getByText(/of pool/).elements()).toHaveLength(0);
});
