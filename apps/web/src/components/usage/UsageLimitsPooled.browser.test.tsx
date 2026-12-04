import {
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  UsageLimitSourceId,
  type UsageLimitSourceSnapshot,
  type ServerProvider,
} from "@t3tools/contracts";
import { CHATGPT_USAGE_URL } from "@t3tools/shared/usageLimits";
import { AsyncResult, Atom } from "effect/reactivity";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { render } from "../../../test/render";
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

describe("UsageLimitsPooled ChatGPT usage card", () => {
  it("names the managed connections it covers", async () => {
    const presentations = new Map([
      [
        EnvironmentId.make("desk"),
        {
          entry: { target: { label: "Desk" } },
          serverConfig: {
            providers: [
              managedChatGpt("chatgpt_work", "ChatGPT Work"),
              managedChatGpt("chatgpt_personal", "ChatGPT Personal"),
            ],
          },
        },
      ],
    ]);
    await using screen = await render(
      <UsageLimitsPooled presentations={presentations} now={Date.parse(checkedAt)} />,
    );

    await expect
      .element(screen.getByText("ChatGPT Work on Desk, ChatGPT Personal on Desk"))
      .toBeVisible();
    await expect
      .element(screen.getByText("View usage in ChatGPT with your connected account."))
      .toBeVisible();
  });
});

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
    await expect.element(screen.getByText("+30%", { exact: true })).toBeVisible();
    await expect.element(screen.getByText("+30% in 30m")).toBeVisible();

    await screen.rerender(
      <UsageLimitsPooled presentations={presentations} now={Date.parse("2026-10-25T18:00:00Z")} />,
    );
    await expect.element(screen.getByText(/^\+\d+%$/)).not.toBeInTheDocument();
  });
});

it("renders compact quota meters and shows the cooldown after a manual refresh", async () => {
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
  await expect.element(screen.getByRole("rowheader", { name: "Gemini" })).toBeVisible();
  await expect.element(screen.getByRole("rowheader", { name: "Claude and GPT" })).toBeVisible();
  await expect.element(screen.getByRole("img", { name: "Weekly: 23% left" })).toBeVisible();
  await expect.element(screen.getByRole("img", { name: "Five hour: 60% left" })).toBeVisible();
  const button = screen.getByRole("button", { name: "Refresh" });
  await button.click();
  expect(refresh).toHaveBeenCalledExactlyOnceWith({
    environmentId,
    input: { sourceId, accountId: "agy-owner" },
  });
  await expect.element(button).toBeDisabled();
  await expect.element(screen.getByText(/^Refresh available in /)).toBeVisible();
});

describe("UsageLimitsPooled pool bars", () => {
  const now = Date.parse("2026-10-25T16:00:00Z");
  function claude(
    instanceId: string,
    email: string,
    plan: string,
    windows: ReadonlyArray<{ id: string; label: string; kind: "session" | "weekly"; used: number }>,
    extra: Partial<ServerProvider["usageLimits"] & object> = {},
  ): ServerProvider {
    return {
      ...managedChatGpt(instanceId, "Claude"),
      driver: ProviderDriverKind.make("claudeAgent"),
      auth: { status: "authenticated", email, label: plan },
      usageLimits: {
        checkedAt,
        windows: windows.map(({ used, ...window }) => ({
          ...window,
          usedPercent: used,
          resetsAt: "2026-10-26T16:00:00.000Z",
        })),
        ...extra,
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
            claude("claude_a", "work@example.com", "Claude Max 5x", [
              { id: "five_hour", label: "Session", kind: "session", used: 20 },
              { id: "seven_day", label: "Weekly", kind: "weekly", used: 40 },
              { id: "seven_day_fable", label: "Weekly · Fable", kind: "weekly", used: 10 },
            ]),
          ],
        },
      },
    ],
    [
      EnvironmentId.make("laptop"),
      {
        entry: { target: { label: "Laptop" } },
        serverConfig: {
          providers: [
            claude(
              "claude_b",
              "work@other.example",
              "Claude Pro",
              [
                { id: "five_hour", label: "Session", kind: "session", used: 100 },
                { id: "seven_day", label: "Weekly", kind: "weekly", used: 100 },
              ],
              { resetCredits: { availableCount: 1 } },
            ),
          ],
        },
      },
    ],
  ]);

  it("draws one bar per window with each account's slice sized by its plan", async () => {
    await using screen = await render(
      <UsageLimitsPooled presentations={presentations} now={now} />,
    );
    const weekly = screen.getByRole("group", { name: "Weekly", exact: true });
    await expect.element(weekly.getByText("left across all accounts")).toBeVisible();
    // Max 5x weighs five Pro plans: (60 * 5 + 0 * 1) / 6 = 50.
    await expect.element(weekly.getByText("50%", { exact: true }).first()).toBeVisible();
    // Both addresses share "work", so each adds where it signs in instead of its full email.
    const desk = weekly.getByRole("button", { name: /^work · Desk · Weekly: 60% left/ });
    const laptop = weekly.getByRole("button", {
      name: /^work · Laptop · Weekly: 0% left, 17% of the pool,.*1 reset credit banked$/,
    });
    await expect.element(desk).toBeVisible();
    await expect.element(laptop).toBeVisible();
    // The bar is drawn in exact proportion, so the slices split 5:1 like the pooled figure.
    const [deskSlice, laptopSlice] = [
      ...weekly.element().querySelectorAll("[data-pool-slice]"),
    ].map((slice) => slice.getBoundingClientRect().width);
    expect(deskSlice! / laptopSlice!).toBeCloseTo(5, 0);
    expect(screen.getByText(/@/).elements()).toHaveLength(0);
    // The Pro account reports no Fable window, so that bar holds one slice.
    const fable = screen.getByRole("group", { name: "Weekly · Fable" });
    expect(fable.getByRole("button").elements()).toHaveLength(1);
    // With one account behind it, the figure is that account's own, not a total.
    await expect.element(fable.getByText("left", { exact: true })).toBeVisible();
    expect(fable.getByText(/across all accounts|in pool/).elements()).toHaveLength(0);
  });

  it("opens the account's detail card from a slice", async () => {
    await using screen = await render(
      <UsageLimitsPooled presentations={presentations} now={now} />,
    );
    await screen.getByRole("button", { name: /^work · Desk · Weekly: 60% left/ }).click();
    const card = screen.getByRole("dialog");
    await expect.element(card.getByText("Max 5x", { exact: true })).toBeVisible();
    await expect.element(card.getByText("60%", { exact: true })).toBeVisible();
  });

  it("stripes the part of a slice its next refill restores", async () => {
    const striped = (slice: Element) =>
      [...slice.querySelectorAll<HTMLElement>("span")].some((layer) =>
        layer.style.backgroundImage.startsWith("repeating-linear-gradient"),
      );
    await using screen = await render(
      <UsageLimitsPooled presentations={presentations} now={now} />,
    );
    const weekly = screen.getByRole("group", { name: "Weekly", exact: true });
    const [, laptopSlice] = weekly.element().querySelectorAll("[data-pool-slice]");
    expect(striped(laptopSlice!)).toBe(true);

    const pro = claude("claude_b", "work@other.example", "Claude Pro", [
      { id: "seven_day", label: "Weekly", kind: "weekly", used: 100 },
    ]);
    const windows = pro.usageLimits!.windows.map(({ resetsAt: _, ...window }) => window);
    const noRefill = new Map([
      [
        EnvironmentId.make("laptop"),
        {
          entry: { target: { label: "Laptop" } },
          serverConfig: { providers: [{ ...pro, usageLimits: { ...pro.usageLimits!, windows } }] },
        },
      ],
    ]);
    await screen.rerender(<UsageLimitsPooled presentations={noRefill} now={now} />);
    const slice = screen.container.querySelector("[data-pool-slice]");
    expect(striped(slice!)).toBe(false);
  });

  it("opens the account's detail card on hovering the painted slice", async () => {
    await using screen = await render(
      <UsageLimitsPooled presentations={presentations} now={now} />,
    );
    const weekly = screen.getByRole("group", { name: "Weekly", exact: true });
    await page.elementLocator(weekly.element().querySelector("[data-pool-slice]")!).hover();
    await expect
      .element(screen.getByRole("dialog").getByText("Max 5x", { exact: true }))
      .toBeVisible();
  });

  it("keeps a reset credit's result on the account that spent it", async () => {
    refresh.mockReset().mockResolvedValue(AsyncResult.success({ outcome: "reset" }));
    const shared = (credits: number) =>
      new Map([
        [
          EnvironmentId.make("desk"),
          {
            entry: { target: { label: "Desk" } },
            serverConfig: {
              providers: [
                claude(
                  "claude_a",
                  "a@example.com",
                  "Claude Pro",
                  [{ id: "seven_day", label: "Weekly", kind: "weekly", used: 100 }],
                  { resetCredits: { availableCount: credits } },
                ),
                claude(
                  "claude_b",
                  "b@example.com",
                  "Claude Pro",
                  [{ id: "seven_day", label: "Weekly", kind: "weekly", used: 50 }],
                  { resetCredits: { availableCount: 1 } },
                ),
              ],
            },
          },
        ],
      ]);
    await using screen = await render(<UsageLimitsPooled presentations={shared(1)} now={now} />);
    const redeem = async (name: RegExp) => {
      await screen.getByRole("button", { name }).click();
      await screen.getByRole("dialog").getByRole("button", { name: /reset/i }).click();
    };
    await redeem(/^a · Weekly/);
    await screen.getByRole("button", { name: "Use credit" }).click();
    const result = screen.getByText("a · Reset applied. Your windows have cleared.");
    await expect.element(result).toBeVisible();

    // Both accounts share the environment's flow; a canceled confirmation must not take the result.
    await redeem(/^b · Weekly/);
    await screen.getByRole("button", { name: "Cancel" }).click();
    await expect
      .element(screen.getByRole("button", { name: "Use credit" }))
      .not.toBeInTheDocument();
    await expect.element(result).toBeVisible();

    await screen.rerender(<UsageLimitsPooled presentations={shared(0)} now={now} />);
    await expect.element(result).toBeVisible();
  });

  it("lists every account's own session cap apart from the pool", async () => {
    const ultra = (instanceId: string, email: string, used: number) =>
      claude(instanceId, email, "Claude Max 20x", [
        { id: "five_hour", label: "Session", kind: "session", used },
        { id: "seven_day", label: "Weekly", kind: "weekly", used },
      ]);
    const ultras = new Map([
      [
        EnvironmentId.make("desk"),
        {
          entry: { target: { label: "Desk" } },
          serverConfig: {
            providers: [
              ultra("ultra_a", "a@example.com", 30),
              ultra("ultra_b", "b@example.com", 50),
            ],
          },
        },
      ],
    ]);
    await using screen = await render(<UsageLimitsPooled presentations={ultras} now={now} />);
    await expect.element(screen.getByRole("group", { name: "Weekly" })).toBeVisible();
    const sessions = screen.getByRole("group", { name: "Session" });
    expect(sessions.elements()).toHaveLength(1);
    await expect.element(sessions.getByText("Each account has its own cap")).toBeVisible();
    await expect
      .element(sessions.getByRole("button", { name: /^a · Session: 70% left/ }))
      .toBeVisible();
    await expect
      .element(sessions.getByRole("button", { name: /^b · Session: 50% left/ }))
      .toBeVisible();
    // A private cap refills only its own account, never the pool.
    await sessions.getByRole("button", { name: /^a · Session: 70% left/ }).click();
    const card = screen.getByRole("dialog");
    await expect.element(card.getByText("This cap applies to this account only.")).toBeVisible();
    expect(card.getByText(/of pool/).elements()).toHaveLength(0);
  });
});

it("keeps HTTP quota windows that share a label", async () => {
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
          { id: "pro-7d", kind: "weekly", label: "Gemini · Weekly", usedPercent: 10 },
          { id: "flash-7d", kind: "weekly", label: "Gemini · Weekly", usedPercent: 70 },
        ],
      },
    ],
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
    <UsageLimitsPooled presentations={presentations} now={Date.parse(checkedAt)} />,
  );
  await expect.element(screen.getByRole("img", { name: "Weekly: 90% left" })).toBeVisible();
  await expect.element(screen.getByRole("img", { name: "Weekly: 30% left" })).toBeVisible();
});

it("keeps HTTP quota windows of different kinds apart when they share a label", async () => {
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
          { id: "gemini-5h", kind: "session", label: "Gemini · Window", usedPercent: 10 },
          { id: "gemini-7d", kind: "weekly", label: "Gemini · Window", usedPercent: 20 },
          { id: "claude-7d", kind: "weekly", label: "Claude · Window", usedPercent: 60 },
        ],
      },
    ],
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
    <UsageLimitsPooled presentations={presentations} now={Date.parse(checkedAt)} />,
  );
  const table = screen.getByRole("table", { name: "Antigravity owner" });
  expect(table.getByRole("columnheader", { name: "Window" }).elements()).toHaveLength(2);
  const claudeRow = table
    .getByRole("row")
    .elements()
    .find((row) => row.querySelector("[role=rowheader]")?.textContent === "Claude");
  const cells = [...(claudeRow?.querySelectorAll("[role=cell]") ?? [])];
  // Claude reports no session window, so its weekly value sits under the weekly column.
  expect(cells.map((cell) => cell.textContent)).toEqual([
    expect.stringContaining("Not reported"),
    expect.stringContaining("40%"),
  ]);
});
