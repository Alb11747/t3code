import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import {
  compactionRuleBelowMinimum,
  decodeCompactionRules,
  DEFAULT_COMPACTION_RULES,
  StoredCompactionRules,
  type CompactionLimits,
  type CompactionRule,
} from "./compactionLimits.fork.ts";
import { EnvironmentId, ProjectId, ScheduledTaskId, ThreadId } from "./baseSchemas.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";
import {
  patchCompactionLimits,
  resolveCompactionLimits,
  savedCompactionLimits,
  threadTypeOf,
  type CompactionLimitsThread,
} from "./resolveCompactionLimits.fork.ts";
import { ServerSettingsPatch } from "./settings.ts";

const projectId = ProjectId.make("project:limits");
const thread = (fields: Partial<CompactionLimitsThread> = {}): CompactionLimitsThread => ({
  projectId,
  lineage: {
    rootThreadId: ThreadId.make("thread:limits"),
    parentThreadId: null,
    relationshipToParent: null,
  },
  ...fields,
});
const reportTo = { threadId: ThreadId.make("thread:coordinator") };
const claude = {
  driver: "claudeAgent",
  providerInstanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-opus-5-5",
  models: [{ slug: "claude-opus-5-5", aliases: ["opus"] }],
};
const codex = {
  driver: "codex",
  providerInstanceId: ProviderInstanceId.make("codex_work"),
  model: "gpt-6.3-astra",
  models: [],
};
const effective = (input: Parameters<typeof resolveCompactionLimits>[0]) => {
  const { reminder, autoCompact, provider } = resolveCompactionLimits(input);
  return [reminder.effective, autoCompact.effective, provider.effective];
};

describe("threadTypeOf", () => {
  it("takes the first type that fits", () => {
    const subagent = {
      lineage: {
        rootThreadId: ThreadId.make("thread:root"),
        parentThreadId: ThreadId.make("thread:root"),
        relationshipToParent: "subagent" as const,
      },
    };
    const scheduledTaskId = ScheduledTaskId.make("schedule:1");
    expect(threadTypeOf(thread())).toBe("regular");
    expect(threadTypeOf(thread({ reportTo }))).toBe("owner");
    expect(threadTypeOf(thread({ reportTo: { ...reportTo, on: "never" } }))).toBe("regular");
    expect(threadTypeOf(thread({ reportTo, ...subagent }))).toBe("subagent");
    expect(
      threadTypeOf(
        thread({
          delegatedFrom: {
            environmentId: EnvironmentId.make("env:other"),
            threadId: ThreadId.make("thread:parent"),
            title: "Parent",
          },
        }),
      ),
    ).toBe("subagent");
    expect(threadTypeOf(thread({ ...subagent, scheduledTaskId }))).toBe("scheduled");
    expect(threadTypeOf(thread({ scheduledTaskId, routerCoordinator: true }))).toBe("coordinator");
  });
});

describe("resolveCompactionLimits", () => {
  const rules = DEFAULT_COMPACTION_RULES;

  it("changes only coordinators and owners by default", () => {
    for (const provider of [claude, codex]) {
      const limits = [200_000, 300_000, 400_000];
      expect(
        effective({ thread: thread({ routerCoordinator: true }), rules, ...provider }),
      ).toEqual(limits);
      expect(effective({ thread: thread({ reportTo }), rules, ...provider })).toEqual(limits);
    }
    expect(effective({ thread: thread(), rules, ...claude })).toEqual([200_000, "off", "off"]);
    expect(effective({ thread: thread(), rules, ...codex })).toEqual([120_000, "off", "off"]);
    expect(
      effective({
        thread: thread({ scheduledTaskId: ScheduledTaskId.make("schedule:1") }),
        rules,
        ...claude,
      }),
    ).toEqual([200_000, "off", "off"]);
  });

  it("takes each limit from the most specific rule that sets it", () => {
    const list: ReadonlyArray<CompactionRule> = [
      { match: {}, limits: { reminder: 90_000 } },
      { match: { threadType: "coordinator" }, limits: { reminder: 210_000, provider: 410_000 } },
      { match: { projectId, model: "opus" }, limits: { provider: 420_000 } },
      { match: { projectId, threadType: "coordinator" }, limits: { autoCompact: 330_000 } },
      { match: { projectId: ProjectId.make("project:other") }, limits: { provider: 1 } },
    ];
    const coordinator = thread({ routerCoordinator: true });
    const resolved = resolveCompactionLimits({ thread: coordinator, rules: list, ...claude });
    expect(resolved.reminder).toEqual({
      effective: 210_000,
      source: "rule",
      match: { threadType: "coordinator" },
    });
    expect(resolved.autoCompact.effective).toBe(330_000);
    expect(resolved.provider.effective).toBe(420_000);
    expect(effective({ thread: thread(), rules: list, ...codex })).toEqual([90_000, "off", "off"]);
  });

  it("breaks ties by thread type, model, instance, driver, then project", () => {
    const matches = [
      { projectId },
      { driver: ProviderDriverKind.make("claudeAgent") },
      { providerInstanceId: claude.providerInstanceId },
      { model: "claude-opus-5-5" },
      { threadType: "regular" as const },
    ];
    const list = matches.map((match, index) => ({ match, limits: { provider: index + 1 } }));
    for (let count = 1; count <= list.length; count += 1) {
      const subset = list.slice(0, count);
      expect(effective({ thread: thread(), rules: subset, ...claude })[2]).toBe(count);
      expect(effective({ thread: thread(), rules: subset.toReversed(), ...claude })[2]).toBe(count);
    }
  });

  it("lets the thread win, including to turn a limit off", () => {
    const resolved = resolveCompactionLimits({
      thread: thread({
        routerCoordinator: true,
        compactionLimits: { reminder: "off", provider: 250_000 },
      }),
      rules,
      ...claude,
    });
    expect(resolved.reminder).toEqual({ saved: "off", effective: "off", source: "thread" });
    expect(resolved.autoCompact).toEqual({
      effective: 300_000,
      source: "rule",
      match: { threadType: "coordinator" },
    });
    expect(resolved.provider).toEqual({ saved: 250_000, effective: 250_000, source: "thread" });
    expect(resolved.providerCompactsFirst).toBe(true);
    expect(
      resolveCompactionLimits({ thread: thread(), rules, ...claude }).providerCompactsFirst,
    ).toBe(false);
  });
});

describe("other providers", () => {
  it("shows no limit in effect where T3 applies none, and keeps what the thread saves", () => {
    const resolved = resolveCompactionLimits({
      thread: thread({ routerCoordinator: true, compactionLimits: { autoCompact: 300_000 } }),
      rules: DEFAULT_COMPACTION_RULES,
      ...codex,
      driver: "opencode",
    });
    expect(resolved.reminder).toEqual({ effective: "off", source: "unsupported" });
    expect(resolved.autoCompact).toEqual({
      saved: 300_000,
      effective: "off",
      source: "unsupported",
    });
  });
});

describe("threads saved before the three limits", () => {
  it("keeps what each saved number did on its provider", () => {
    const old = thread({ routerCoordinator: true, autoCompactLimit: 200_000 });
    // Claude also compacted at the number; Codex only reminded.
    expect(effective({ thread: old, rules: DEFAULT_COMPACTION_RULES, ...claude })).toEqual([
      200_000,
      "off",
      200_000,
    ]);
    expect(effective({ thread: old, rules: DEFAULT_COMPACTION_RULES, ...codex })).toEqual([
      200_000,
      "off",
      "off",
    ]);
  });

  // Incident: a long-running Codex thread with a 200k reminder and a 300k native limit moved to
  // Claude, which then compacted at 200k in the middle of three turns within 50 minutes.
  it("never reads a reminder as a provider limit when both numbers are saved", () => {
    const both = thread({ autoCompactLimit: 200_000, codexNativeAutoCompactLimit: 300_000 });
    for (const provider of [codex, claude]) {
      expect(effective({ thread: both, rules: [], ...provider })).toEqual([
        200_000,
        "off",
        300_000,
      ]);
    }
  });

  it("follows the rules once nothing is saved", () => {
    const cleared = thread({ autoCompactLimit: null, codexNativeAutoCompactLimit: null });
    expect(savedCompactionLimits(cleared, "claudeAgent")).toEqual({});
  });
});

describe("patchCompactionLimits", () => {
  it("sets, clears and keeps each limit on its own", () => {
    const saved = thread({ compactionLimits: { reminder: 200_000, provider: 400_000 } });
    expect(patchCompactionLimits(saved, "codex", { autoCompact: 300_000, provider: null })).toEqual(
      { compactionLimits: { reminder: 200_000, autoCompact: 300_000 } },
    );
  });

  it("writes an old thread's other limits down with the meaning they had", () => {
    expect(
      patchCompactionLimits(thread({ autoCompactLimit: 200_000 }), "claudeAgent", {
        autoCompact: 150_000,
      }),
    ).toEqual({
      compactionLimits: { reminder: 200_000, autoCompact: 150_000, provider: 200_000 },
      autoCompactLimit: null,
      codexNativeAutoCompactLimit: null,
    });
  });
});

const decodePatch = Schema.decodeUnknownSync(ServerSettingsPatch);

describe("compaction rules", () => {
  const good = { match: { threadType: "owner" }, limits: { provider: 400_000 } };

  it("skips a stored rule this version cannot read instead of widening it or failing", () => {
    const decode = Schema.decodeUnknownSync(StoredCompactionRules);
    expect(
      decode([
        good,
        { match: { threadType: "someday" }, limits: { provider: 400_000 } },
        { match: { branch: "main" }, limits: { provider: 400_000 } },
        { match: {}, limits: { provider: -1 } },
        "bad",
      ]),
    ).toEqual([good]);
    expect(decode("bad")).toEqual(DEFAULT_COMPACTION_RULES);
    // Converted from an older per-model limit, which had no minimum.
    const low = { match: { model: "opus" }, limits: { provider: 150_000 } };
    expect(decode([low])).toEqual([low]);
  });

  it("refuses to write a rule it would skip, and tells one that compacts below the minimum", () => {
    const accepts = (rule: unknown) => decodeCompactionRules([rule])._tag === "Success";
    expect(accepts(good)).toBe(true);
    expect(accepts({ match: { branch: "main" }, limits: {} })).toBe(false);
    const low = (limits: CompactionLimits) => compactionRuleBelowMinimum({ match: {}, limits });
    expect(low({ autoCompact: 150_000 })).toBe(true);
    expect(low({ provider: 150_000 })).toBe(true);
    expect(low({ reminder: 90_000, provider: "off" })).toBe(false);
  });

  // The web app saves the whole list, so a rule converted from an older, lower limit must not
  // block a change to another one.
  it("accepts a patch that carries a converted rule below the minimum", () => {
    const compactionRules = [
      { match: { model: "opus" }, limits: { provider: 150_000 } },
      { match: { threadType: "owner" }, limits: { provider: 400_000 } },
    ];
    expect(decodePatch({ compactionRules })).toEqual({ compactionRules });
  });
});
