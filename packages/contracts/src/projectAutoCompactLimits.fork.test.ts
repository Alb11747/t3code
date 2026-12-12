import { describe, expect, it } from "vite-plus/test";

import { resolveEffectiveAutoCompactLimit } from "./projectAutoCompactLimits.fork.ts";

const settings = {
  projectSettingsOverrides: {
    "project-a": { defaultAutoCompactLimits: { claudeAgent: 300_000 } },
  },
  providerInstances: {
    claudeWork: {
      driver: "claudeAgent",
      config: { autoCompactLimits: { "claude-opus-5-5": 500_000, "claude-haiku-5-5": "bad" } },
    },
  },
};

const thread = (overrides: {
  readonly autoCompactLimit?: number | null;
  readonly projectId?: string;
  readonly instanceId?: string;
  readonly model?: string;
}) => ({
  autoCompactLimit: overrides.autoCompactLimit ?? null,
  projectId: overrides.projectId ?? "project-a",
  modelSelection: {
    instanceId: overrides.instanceId ?? "claudeWork",
    model: overrides.model ?? "claude-opus-5-5",
  },
});

describe("resolveEffectiveAutoCompactLimit", () => {
  it("prefers the thread's own limit", () => {
    expect(
      resolveEffectiveAutoCompactLimit(settings, thread({ autoCompactLimit: 250_000 })),
    ).toEqual({ tokens: 250_000, source: "thread" });
  });

  it("shows only the thread's own limit before its provider is known", () => {
    const unresolved = { ...thread({}), modelSelection: null };
    expect(resolveEffectiveAutoCompactLimit(settings, unresolved)).toBeNull();
    expect(
      resolveEffectiveAutoCompactLimit(settings, { ...unresolved, autoCompactLimit: 250_000 }),
    ).toEqual({ tokens: 250_000, source: "thread" });
  });

  it("falls back to the project default for the instance's driver", () => {
    expect(resolveEffectiveAutoCompactLimit(settings, thread({}))).toEqual({
      tokens: 300_000,
      source: "project",
    });
  });

  it("then to the instance's per-model map, skipping bad entries", () => {
    expect(resolveEffectiveAutoCompactLimit(settings, thread({ projectId: "project-b" }))).toEqual({
      tokens: 500_000,
      source: "provider",
    });
    expect(
      resolveEffectiveAutoCompactLimit(
        settings,
        thread({ projectId: "project-b", model: "claude-haiku-5-5" }),
      ),
    ).toBeNull();
  });

  it("treats an instance without an entry as its default driver", () => {
    expect(
      resolveEffectiveAutoCompactLimit(settings, thread({ instanceId: "claudeAgent" })),
    ).toEqual({ tokens: 300_000, source: "project" });
    expect(resolveEffectiveAutoCompactLimit(settings, thread({ instanceId: "codex" }))).toBeNull();
  });
});
