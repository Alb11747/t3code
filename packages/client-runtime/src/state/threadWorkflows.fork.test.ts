import { describe, expect, it } from "vite-plus/test";
import { canForkProjectedCompactionItem, getUserQueuedThreadRuns } from "./threadWorkflows.ts";
const compactionForkInput = () =>
  ({
    projectedItem: {
      sourceThreadId: "source-thread",
      item: { type: "compaction", runId: "compact-run", status: "completed" },
    },
    support: {
      run: { id: "compact-run", status: "completed" },
      providerTurn: { nativeTurnRef: { nativeId: "native-compact-turn", strength: "strong" } },
      providerSession: { capabilities: capabilities({ nativeFork: true }) },
    },
  }) as unknown as Parameters<typeof canForkProjectedCompactionItem>[0];

const capabilities = ({ nativeFork = false, portableFork = false } = {}) =>
  ({
    threads: { canForkThread: nativeFork, canForkFromTurn: nativeFork },
    identity: { nativeThreadIds: nativeFork ? "strong" : "none" },
    context: { supportsFullThreadHandoff: portableFork },
  }) as never;
describe("thread workflows", () => {
  it("keeps pending FYIs out of the queue while exposing uncertain deliveries", () => {
    const pending = { id: "pending", status: "queued", inboxOnly: true };
    const uncertain = { ...pending, id: "uncertain", deliveryUncertain: true };
    const regular = { id: "regular", status: "queued" };
    expect(
      getUserQueuedThreadRuns({ runs: [pending, uncertain, regular], messages: [] } as never),
    ).toEqual([uncertain, regular]);
  });

  it("forks paged compactions without source control records while respecting live run status", () => {
    const input = compactionForkInput();
    const projectedItem = {
      ...input.projectedItem,
      compactionForkSupport: {
        runStatus: input.support.run!.status,
        nativeTurnRef: input.support.providerTurn!.nativeTurnRef,
        capabilities: input.support.providerSession!.capabilities,
      },
    };
    const support = { run: null, providerTurn: null, providerSession: null };
    expect(canForkProjectedCompactionItem({ projectedItem, support })).toBe(true);
    expect(
      canForkProjectedCompactionItem({
        projectedItem,
        support: { ...support, run: { ...input.support.run!, status: "running" } },
      }),
    ).toBe(false);
    expect(
      canForkProjectedCompactionItem({
        projectedItem: {
          ...projectedItem,
          compactionForkSupport: {
            ...projectedItem.compactionForkSupport,
            nativeTurnRef: {
              ...projectedItem.compactionForkSupport.nativeTurnRef!,
              strength: "weak",
            },
          },
        },
        support,
      }),
    ).toBe(false);
  });

  it("forks a compaction-only turn without requiring an assistant response", () => {
    const input = compactionForkInput();
    expect(canForkProjectedCompactionItem(input)).toBe(true);
    for (const status of ["waiting", "interrupted", "failed", "cancelled"] as const) {
      expect(
        canForkProjectedCompactionItem({
          ...input,
          support: { ...input.support, run: { ...input.support.run!, status } },
        }),
      ).toBe(true);
    }
  });

  it("waits for the containing run to finish even when automatic compaction has completed", () => {
    const input = compactionForkInput();
    expect(
      canForkProjectedCompactionItem({
        ...input,
        support: { ...input.support, run: { ...input.support.run!, status: "running" } },
      }),
    ).toBe(false);
    expect(
      canForkProjectedCompactionItem({
        ...input,
        projectedItem: {
          ...input.projectedItem,
          item: { ...input.projectedItem.item, status: "running" },
        },
      }),
    ).toBe(false);
  });

  it("does not offer compaction forks without a source run or after rollback", () => {
    const input = compactionForkInput();
    expect(
      canForkProjectedCompactionItem({ ...input, support: { ...input.support, run: null } }),
    ).toBe(false);
    expect(
      canForkProjectedCompactionItem({
        ...input,
        support: { ...input.support, run: { ...input.support.run!, status: "rolled_back" } },
      }),
    ).toBe(false);
  });

  it("requires an exact native compaction boundary instead of relying on a changing source head", () => {
    const input = compactionForkInput();
    expect(
      canForkProjectedCompactionItem({
        ...input,
        support: { ...input.support, providerSession: null },
      }),
    ).toBe(true);
    expect(
      canForkProjectedCompactionItem({
        ...input,
        support: {
          ...input.support,
          providerTurn: {
            ...input.support.providerTurn!,
            nativeTurnRef: { ...input.support.providerTurn!.nativeTurnRef!, nativeId: null },
          },
        },
      }),
    ).toBe(false);
    expect(
      canForkProjectedCompactionItem({
        ...input,
        support: {
          ...input.support,
          providerTurn: {
            ...input.support.providerTurn!,
            nativeTurnRef: {
              ...input.support.providerTurn!.nativeTurnRef!,
              strength: "weak",
            },
          },
        },
      }),
    ).toBe(false);
    expect(
      canForkProjectedCompactionItem({
        ...input,
        support: { ...input.support, providerTurn: null, providerSession: null },
      }),
    ).toBe(false);
  });

  it("allows portable compaction forks but hides actions for an incapable provider", () => {
    const input = compactionForkInput();
    expect(
      canForkProjectedCompactionItem({
        ...input,
        support: {
          ...input.support,
          providerTurn: null,
          providerSession: {
            ...input.support.providerSession!,
            capabilities: capabilities({ portableFork: true }),
          },
        },
      }),
    ).toBe(true);
    expect(
      canForkProjectedCompactionItem({
        ...input,
        support: {
          ...input.support,
          providerSession: { ...input.support.providerSession!, capabilities: capabilities() },
        },
      }),
    ).toBe(false);
  });
});
