import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as FileSystem from "effect/FileSystem";
import * as TestClock from "effect/testing/TestClock";
import {
  claudeLaunch,
  clearNotice,
  lowAnnouncements,
  lowStatus,
  providerLow,
  readLow,
} from "./ProviderLow.fork.ts";
import {
  routeRefusal,
  strictHeaders,
  accountRoom,
  strictTurnDecision,
} from "./SwitchAdmission.fork.ts";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { incidentMessage } from "./SwitchIncident.fork.ts";
import { OrchestrationV2StoredEvent } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import {
  emptyInventory,
  inventoryMarker,
  inventoryPage,
  omittedSources,
  recoverInventory,
} from "./SwitchInventory.fork.ts";
import { logicalTurn, preflight } from "./SwitchDispatch.fork.ts";

const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decode = Schema.decodeUnknownSync(Schema.toType(OrchestrationV2StoredEvent));
const now = Date.parse("2027-01-01T01:00:00Z");
const until = "2027-01-01T01:05:00Z";
const row = {
  low: false,
  since: null,
  reason: "ok",
  quality: "fresh",
  observedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
  validUntil: until,
};
const low = { ...row, low: true, since: row.observedAt };
describe("low mode", () => {
  const record = (
    revision: number,
    codex: typeof row | typeof low = row,
    claude: typeof row | typeof low = row,
  ) => ({
    revision,
    version: 2,
    providers: { codex, claude },
    updatedAt: row.observedAt,
    nativeRestricted: codex.low || claude.low,
  });
  const primary = JSON.stringify(record(2, low));
  const restart = JSON.stringify(record(3, row, low));
  it("selects the highest valid copy, with primary winning ties", () => {
    expect(readLow(primary, restart, now)?.claude.low).toBe(true);
    expect(readLow(restart, primary, now)?.claude.low).toBe(true);
    expect(readLow(primary, JSON.stringify(record(2)), now)?.codex.low).toBe(true);
    expect(readLow("{", restart, now)?.revision).toBe(3);
    expect(readLow(primary, "", now)?.revision).toBe(2);
    for (const change of [
      { version: 1 },
      { revision: 0 },
      { revision: Number.MAX_SAFE_INTEGER + 1 },
      { updatedAt: until },
      { updatedAt: "2027-01-01T01:00:00" },
      { nativeRestricted: false },
      { providers: { codex: low, claude: row, other: row } },
      { providers: { codex: low } },
      ...[
        { since: null },
        { since: until },
        { clearedAt: row.observedAt },
        { observedAt: until },
        { validUntil: row.observedAt },
        { quality: "uncertain", observedAt: "bad" },
        { reason: 1 },
      ].map((patch) => ({ providers: { codex: { ...low, ...patch }, claude: row } })),
    ]) {
      const invalid = JSON.stringify({ ...record(4, low), ...change });
      expect(readLow(invalid, "", now)).toBeUndefined();
      expect(readLow(invalid, restart, now)?.revision).toBe(3);
    }
  });

  it("keeps expired decisions and accepts a missed exit carried by uncertain data", () => {
    expect(readLow(primary, "", Date.parse(until))?.codex.low).toBe(true);
    expect(readLow(JSON.stringify(record(4)), "", Date.parse(until))?.codex.low).toBe(false);
    const cleared = { ...row, quality: "uncertain", observedAt: null, validUntil: null };
    const exit = JSON.stringify({
      ...record(5),
      providers: { codex: { ...cleared, clearedAt: row.observedAt }, claude: row },
    });
    const status = lowStatus(readLow(primary, exit, Date.parse(until)));
    expect(status.restriction).toBeUndefined();
    expect(lowAnnouncements()("warm", "next", status)).toBe(clearNotice);
  });

  it("deduplicates each recipient and announces changes, clear and re-entry", () => {
    const announce = lowAnnouncements();
    const codex = lowStatus(readLow(primary, "", now));
    const claude = lowStatus(readLow(primary, restart, now));
    const clear = lowStatus(readLow(JSON.stringify(record(4)), "", now));
    expect(announce("root", "1", clear)).toBeUndefined();
    expect(announce("root", "1", codex)).toContain("Leads on Codex");
    expect(announce("root", "1", codex)).toBeUndefined();
    expect(announce("child", "1", codex)).toContain("checkpoint omitted work");
    expect(announce("root", "1", claude)).toContain("Leads on Claude");
    expect(announce("root", "1", codex)).toContain("Leads on Codex");
    expect(announce("root", "1", clear)).toBe(clearNotice);
    expect(announce("root", "1", clear)).toBeUndefined();
    expect(announce("root", "1", codex)).toBeDefined();
    expect(announce("root", "2", codex)).toBeDefined();
  });

  it.effect("checks both files at authorization, preserving user forks and disabled behavior", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(now);
      const files = new Map<string, string>();
      const fs = FileSystem.makeNoop({
        readFileString: (path) => Effect.succeed(files.get(path) ?? ""),
      });
      const make = (flag: string) =>
        providerLow(fs).pipe(
          Effect.provideService(HostProcess.Environment, { T3_PROVIDER_LOW_V2: flag }),
          Effect.provideService(HostProcess.HomeDirectory, "/service"),
        );
      const disabled = yield* make("0");
      expect(yield* disabled.forkDenial(true)).toBeUndefined();
      expect(yield* disabled.notice("root", "1")).toBeUndefined();
      const mode = yield* make("1");
      expect(yield* mode.forkDenial(false)).toBeUndefined();
      expect(yield* mode.forkDenial(true)).toContain("state unknown");
      expect(yield* mode.notice("root", "1")).toContain("Codex and Claude");
      const base = "/service/Local/Agents/State/provider-low-v2";
      files.set(base + ".json", primary);
      expect(yield* mode.forkDenial(true)).toContain("Leads on Codex");
      expect(yield* mode.forkDenial(false)).toBeUndefined();
      files.set(base + ".restart.json", JSON.stringify(record(4)));
      expect(yield* mode.forkDenial(true)).toBeUndefined();
      expect(yield* mode.notice("root", "1")).toBe(clearNotice);
      files.clear();
      expect(yield* mode.forkDenial(true)).toContain("state unknown");
      files.set(base + ".json", JSON.stringify(record(1)));
      expect(yield* mode.forkDenial(true)).toBeUndefined();
    }),
  );

  it("matches only native Claude launch tools", () => {
    for (const name of ["Agent", "Task", "Workflow"]) expect(claudeLaunch.test(name)).toBe(true);
    for (const name of ["TaskOutput", "TaskStop", "SendMessage", "mcp__t3_code__delegate_task"])
      expect(claudeLaunch.test(name)).toBe(false);
  });
});

describe("switch evidence", () => {
  it.each(["codex", "claude"] as const)(
    "%s requires matching final structured evidence",
    (provider) => {
      const input = {
        provider,
        origin: "final-root" as const,
        expectedRequestId: "root-1",
        firstDeniedAt: now,
        now,
        expectedSwitchMs: 5000,
      };
      const error = {
        type: provider === "codex" ? "usage_limit_reached" : "rate_limit_error",
        message: "All eligible accounts are limited.",
        switch_scope: "all_eligible",
        switch_reason: "subscription_quota",
        retry_at: "2027-01-01T02:00:00Z",
        request_id: "root-1",
        ...(provider === "codex" ? { resets_at: 1798768800 } : {}),
      };
      const raw = { ...(provider === "claude" ? { type: "error" } : {}), error };
      expect(routeRefusal(raw, input)?.id).toBe("root-1");
      for (const origin of ["overload", "compaction", "nested", "recovered", "unknown"] as const)
        expect(routeRefusal(raw, { ...input, origin })).toBeUndefined();
      for (const change of [
        { switch_scope: undefined },
        { request_id: "side-1" },
        { retry_at: undefined },
        { resets_at: 1 },
        { switch_reason: "strict_floor" },
        { switch_reason: "policy" },
      ])
        expect(routeRefusal({ ...raw, error: { ...error, ...change } }, input)).toBeUndefined();
      expect(routeRefusal(raw, { ...input, now: now + 3595000 })).toBeUndefined();
    },
  );
  it("binds generation and rejects expired or tripped admissions", () => {
    const move = {
      move: "11111111-1111-4111-8111-111111111111",
      epoch: "epoch-7",
      turn: "turn-1",
      generation: "gen-3",
    };
    const proof = {
      capable: true,
      generation: "gen-3",
      tripped: false,
      fresh_headroom: true,
      revision: "r1",
      expires_at: until,
    };
    expect(strictHeaders(move, proof, now)).toEqual({
      "X-T3-Switch-Version": "2",
      "X-T3-Switch-Move": move.move,
      "X-T3-Switch-Turn": move.turn,
      "X-T3-Switch-Epoch": "epoch-7",
      "X-T3-Switch-Generation": "gen-3",
      "X-T3-Plan-Only": "1",
    });
    for (const changes of [
      { tripped: true },
      { generation: "old" },
      { capable: false },
      { revision: "" },
      { fresh_headroom: false },
    ])
      expect(strictHeaders(move, { ...proof, ...changes }, now)).toBeUndefined();
    expect(strictHeaders(move, proof, Date.parse(until))).toBeUndefined();
  });
});

it("delivers a disabled trip with stable identities after restart, without echoing arbitrary metadata", () => {
  const thread = ThreadId.make("fixture");
  const incident = {
    id: "incident-1",
    generation: "gen-4",
    observed_at: "2027-01-01T01:01:00Z",
    provider: "codex",
    reason: "debit",
  };
  const raw = {
    capable: false,
    generation: "gen-4",
    tripped: true,
    fresh_headroom: false,
    incident,
  };
  const at = now + 60_000;
  const command = incidentMessage(raw, thread, at);
  expect(command?.messageId).toBe("message:switch-debit:incident-1");
  expect(incidentMessage(raw, thread, at + 60_000)).toEqual(command);
  for (const change of [
    { tripped: false },
    { incident: undefined },
    { generation: "other" },
    { incident: { ...incident, id: "bad\nfield" } },
  ])
    expect(incidentMessage({ ...raw, ...change }, thread, at)).toBeUndefined();
});

describe("actual account remaining basis points", () => {
  it.each([
    ["codex", "switch"],
    ["codex", "new-turn"],
    ["claude", "switch"],
    ["claude", "new-turn"],
  ] as const)("%s %s accepts equality and rejects either shortfall", (provider, phase) => {
    const weeklyBp = phase === "switch" ? 1000 : 500;
    const shortBp = provider === "claude" ? weeklyBp * 3 : weeklyBp;
    const meter = {
      provider,
      owner: "account",
      observedAt: now,
      validUntil: now + 1,
      weeklyBp,
      shortBp,
      extraUsage: "off" as const,
    };
    expect(accountRoom(meter, "account", phase, now)).toBe("available");
    for (const change of [{ weeklyBp: weeklyBp - 1 }, { shortBp: shortBp - 1 }])
      expect(accountRoom({ ...meter, ...change }, "account", phase, now)).toBe("low");
    for (const change of [
      { weeklyBp: null },
      { shortBp: null },
      { owner: "other" },
      { validUntil: now },
      { observedAt: now + 1 },
    ])
      expect(accountRoom({ ...meter, ...change }, "account", phase, now)).toBe("unknown");
    if (provider === "claude")
      for (const extraUsage of ["unknown", "on"] as const)
        expect(accountRoom({ ...meter, extraUsage }, "account", phase, now)).toBe("unknown");
  });
  it("waits on both low, prefers current refill, never moves on unknown", () => {
    expect(strictTurnDecision("low", "low")).toBe("hold");
    expect(strictTurnDecision("available", "available")).toBe("continue");
    expect(strictTurnDecision("unknown", "available")).toBe("hold");
    expect(strictTurnDecision("low", "available")).toBe("revalidate-switch");
  });
});

it.effect("retains omitted work across persisted pages, cancellation and late output", () =>
  Effect.gen(function* () {
    const threadId = ThreadId.make("inventory-thread");
    const occurredAt = DateTime.makeUnsafe(now);
    const stored = (sequence: number, type: string, payload: unknown) =>
      decode({
        sequence,
        commandId: null,
        event: { id: "event-" + sequence, threadId, occurredAt, type, payload },
      });
    const item = (sequence: number, fields: Record<string, unknown>) =>
      stored(sequence, "turn-item.updated", {
        id: "item-" + sequence,
        threadId,
        runId: "run-private",
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: sequence,
        status: "completed",
        title: null,
        startedAt: null,
        completedAt: occurredAt,
        updatedAt: occurredAt,
        ...fields,
      });
    const events = [
      item(1, {
        type: "assistant_message",
        messageId: "promise",
        text: "private earlier commitment",
        streaming: false,
      }),
      item(2, { type: "file_change", fileName: "private path", diffStr: "private edit" }),
      stored(3, "run.background-work-cancelled", {
        runId: "run-private",
        restartCancelledBackgroundWork: [{ kind: "shell", label: "private job", id: "job" }],
      }),
      ...Array.from({ length: 125 }, (_, i) =>
        item(i + 4, {
          type: "assistant_message",
          messageId: "answer-" + Math.min(i, 123),
          text: "private answer",
          phase: "final_answer",
          streaming: false,
        }),
      ),
      stored(129, "run.output-submitted", {
        runId: "run-private",
        output: { value: "private late result", submittedAt: until },
      }),
      item(130, {
        type: "user_message",
        createdBy: "system",
        creationSource: "server",
        scheduledTaskId: "private schedule",
        inputIntent: "turn_start",
        messageId: "scheduled",
        text: "private input",
        attachments: [],
      }),
      item(131, { type: "file_search", pattern: "private query" }),
      stored(132, "thread.visit-recorded", { lastVisitedAt: occurredAt }),
    ];
    const sink = {
      stream: (range?: { afterSequence?: number; throughSequence?: number }) =>
        Stream.fromIterable(
          events.filter(
            ({ sequence }) =>
              sequence > (range?.afterSequence ?? 0) && sequence <= (range?.throughSequence ?? 0),
          ),
        ),
    };
    const first = yield* inventoryPage(sink, threadId, 0, 131);
    const marker = inventoryMarker(emptyInventory, first, 131);
    expect(marker.resume.cursor).toBe(128);
    expect(marker.finals.map((x) => x.sequence)).toEqual([125, 126, 128]);
    expect(marker.gaps).toContain("backfill");
    expect(recoverInventory(encode(marker), 131)?.cursor).toBe(128);
    expect(recoverInventory(encode({ ...marker, latestInput: 2 }), 131)).toBeUndefined();
    expect(recoverInventory("{", 131)).toBeUndefined();
    const last = yield* inventoryPage(sink, threadId, marker.resume.cursor, 131);
    const end = inventoryMarker(marker, last, 131);
    expect(end.latestInput).toBe(130);
    expect(end.resume.cursor).toBe(128);
    expect(end.complete).toBe(false);
    const restored = recoverInventory(encode(end), 132);
    expect(restored?.resume.cursor).toBe(128);
    const expanded = yield* inventoryPage(sink, threadId, restored?.resume.cursor ?? 0, 132);
    expect(expanded.entries.slice(0, 3)).toEqual(last.entries);
    expect(expanded.entries[3]).toMatchObject({ sequence: 132, kind: "unknown-event" });
    expect(
      omittedSources(first.entries, new Set([128]))
        .slice(0, 3)
        .map((x) => x.kind),
    ).toEqual(["statement", "file_change", "run.background-work-cancelled"]);
    expect(last.entries.map((x) => [x.sequence, x.kind])).toEqual([
      [129, "run.output-submitted"],
      [130, "scheduled"],
      [131, "unknown-item"],
    ]);
    expect(first.entries[2]?.run).toBe(last.entries[0]?.run);
    expect(encode([first, last, end])).not.toContain("private");
  }),
);

it("does not reprice a running Claude turn on a rapid drop", () => {
  const meter = {
    provider: "claude" as const,
    owner: "A",
    observedAt: now,
    validUntil: now + 60_000,
    weeklyBp: 8000,
    shortBp: 3000,
    extraUsage: "off" as const,
  };
  expect(accountRoom(meter, "A", "switch", now)).toBe("available");
  for (const [offset, shortBp] of [
    [2803, 400],
    [5795, 0],
  ] as const) {
    const current = accountRoom(
      { ...meter, shortBp, observedAt: now + offset },
      "A",
      "new-turn",
      now + offset,
    );
    expect(strictTurnDecision(current, "low")).toBe("hold");
  }
  expect(
    strictTurnDecision(
      accountRoom({ ...meter, shortBp: 1500 }, "A", "new-turn", now + 6000),
      "available",
    ),
  ).toBe("continue");
});

it("holds the next turn on a reused session without applying its margin mid-turn", () => {
  const binding = logicalTurn({ move: "move", epoch: "epoch", generation: "gen" }, "input-1");
  const account = {
    provider: "claude",
    owner: "A",
    observedAt: now,
    validUntil: now + 60_000,
    weeklyBp: 1000,
    shortBp: 3000,
    extraUsage: "off",
  } as const;
  const admission = {
    capable: true,
    tripped: false,
    fresh_headroom: true,
    revision: "r",
    generation: "gen",
    expires_at: until,
  };
  const snapshot = {
    binding,
    provider: "claude",
    owner: "A",
    originalInput: "input-1",
    phase: "switch",
    disposition: "unsent",
    admission,
    account,
    now,
    funding: "plan-only",
    stopped: false,
    blocked: false,
    enabled: true,
    revision: "initial",
  } as const;
  expect(preflight(snapshot, snapshot).decision).toBe("shadow");
  expect(preflight({ ...snapshot, disposition: "uncertain" }, snapshot).decision).toBe("reconcile");
  expect(logicalTurn(binding, "input-1")).toEqual(binding);
  const during = {
    ...snapshot,
    phase: "in-turn",
    account: { ...account, shortBp: 0 },
    admission: { ...admission, fresh_headroom: false },
  } as const;
  expect(preflight(during, during).decision).toBe("shadow");
  expect(
    preflight(during, { ...during, admission: { ...admission, tripped: true } }).decision,
  ).toBe("hold");
  const next = {
    ...during,
    phase: "new-turn",
    originalInput: "input-2",
    binding: logicalTurn(binding, "input-2"),
  } as const;
  expect(next.binding.turn).not.toBe(binding.turn);
  expect(preflight(next, next).decision).toBe("hold");
  expect(
    preflight(next, { ...next, account: { ...account, shortBp: 1500 }, admission }).decision,
  ).toBe("shadow");
  expect(preflight(next, during).decision).toBe("invalidate");
  expect(preflight(snapshot, { ...snapshot, disposition: "uncertain" }).decision).toBe("reconcile");
  for (const change of [
    { stopped: true },
    { blocked: true },
    { enabled: false },
    { revision: "steered" },
  ])
    expect(preflight(snapshot, { ...snapshot, ...change }).decision).toBe("invalidate");
  expect(preflight(snapshot, { ...snapshot, funding: "override" }).decision).toBe("hold");
});
