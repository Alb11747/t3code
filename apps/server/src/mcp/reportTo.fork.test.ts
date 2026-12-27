import { expect, it } from "@effect/vitest";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  DEFAULT_THREAD_REPORT_ON,
  type ThreadReportTo,
} from "@t3tools/contracts/threadReportTo.fork";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { forwardedLaunchOwner, reportOnChoiceOf, resolveReportTo } from "./reportTo.fork.ts";

const id = ThreadId.make;
const threadsWith = (
  reportTo: Record<string, ThreadReportTo | undefined>,
  archived: ReadonlyArray<string> = [],
  nativeSubagent?: ThreadId,
) => ({
  getThreadShell: (threadId: ThreadId) =>
    Effect.succeed(
      threadId in reportTo
        ? {
            id: threadId,
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            lineage: {
              parentThreadId: threadId === nativeSubagent ? id("parent") : null,
              relationshipToParent: threadId === nativeSubagent ? ("subagent" as const) : null,
              rootThreadId: threadId === nativeSubagent ? id("parent") : threadId,
            },
            reportTo: reportTo[threadId] ?? null,
            archivedAt: archived.includes(threadId) ? DateTime.makeUnsafe(0) : null,
            deletedAt: null,
          }
        : null,
    ),
});
const resolve = (
  reportTo: string,
  threadId: string | undefined,
  threads: ReturnType<typeof threadsWith>,
  reportOn?: "never" | typeof DEFAULT_THREAD_REPORT_ON | "settle" | "turn",
  runtimeMode: RuntimeMode = "full-access",
  linked = false,
  remote?: {
    readonly environmentId: EnvironmentId;
    readonly inspect: (
      environmentId: EnvironmentId,
      threadId: ThreadId,
    ) => Effect.Effect<
      { readonly threadId?: ThreadId; readonly reportTo?: ThreadReportTo },
      OrchestratorMcpFailure
    >;
  },
) =>
  resolveReportTo({
    reportTo,
    reportOn,
    ownerEnvironmentId: remote?.environmentId,
    ...(remote === undefined ? {} : { inspectPeerOwner: remote.inspect }),
    callerThreadId: id("caller-thread"),
    caller: {
      scope: {
        environmentId: EnvironmentId.make("test"),
        capabilities: new Set(),
        issuedAt: 0,
        requestNamespace: "test",
        thread: undefined,
        client: linked
          ? { sessionId: "peer", label: "Peer", access: "auto", linked: true }
          : undefined,
      },
      caller: undefined,
      limits: { runtimeMode, interactionMode: "default" },
    },
    threadId: threadId === undefined ? undefined : id(threadId),
    threads: threads as never,
  }).pipe(
    Effect.map((value) => ({ ok: value })),
    Effect.catch((error) => Effect.succeed({ error: error.message })),
  );

it.effect("resolves caller and thread ids, and refuses self, loops and missing owners", () =>
  Effect.gen(function* () {
    const threads = threadsWith(
      {
        "caller-thread": undefined,
        a: { threadId: id("b") },
        b: { threadId: id("worker") },
        gone: undefined,
      },
      ["gone"],
    );
    expect(yield* resolve("caller", "worker", threads, "turn")).toEqual({
      ok: { threadId: "caller-thread", on: "turn" },
    });
    expect(yield* resolve("self", "worker", threads)).toEqual({
      ok: { threadId: "caller-thread" },
    });
    expect(yield* resolve("caller-thread", undefined, threads)).toEqual({
      ok: { threadId: "caller-thread" },
    });
    expect(yield* resolve("worker", "worker", threads)).toEqual({
      error: expect.stringContaining("itself"),
    });
    // a reports to b, which reports to worker: worker reporting to a would loop.
    expect(yield* resolve("a", "worker", threads)).toEqual({
      error: expect.stringContaining("loop"),
    });
    expect(yield* resolve("missing", "worker", threads)).toEqual({
      error: expect.stringContaining("not found"),
    });
    expect(yield* resolve("gone", "worker", threads)).toEqual({
      error: expect.stringContaining("archived"),
    });
  }),
);

it.effect("requires control of the recipient before setting a reporting relationship", () =>
  Effect.gen(function* () {
    const threads = threadsWith({ unrelated: undefined });
    expect(yield* resolve("unrelated", "caller-thread", threads, undefined, "auto")).toEqual({
      error: expect.stringContaining("above this caller's auto/default limit"),
    });
    expect(yield* resolve("unrelated", "caller-thread", threads, undefined, "auto", true)).toEqual({
      error: expect.stringContaining("may change only threads that link started"),
    });
  }),
);

it.effect("lets a full-access binder name itself as an auto worker's owner, not the reverse", () =>
  Effect.gen(function* () {
    const threads = threadsWith({ "caller-thread": undefined, coordinator: undefined });
    // A full-access coordinator binds a new auto worker to itself.
    expect(yield* resolve("caller", undefined, threads)).toEqual({
      ok: { threadId: id("caller-thread") },
    });
    // An auto thread cannot bind itself to a full-access owner it does not control.
    expect(yield* resolve("coordinator", "caller-thread", threads, undefined, "auto")).toEqual({
      error: expect.stringContaining("above this caller's auto/default limit"),
    });
  }),
);

it.effect("refuses a provider-native subagent as a report recipient", () =>
  Effect.gen(function* () {
    const threads = threadsWith({ native: undefined }, [], id("native"));
    expect(yield* resolve("native", "worker", threads)).toEqual({
      error: expect.stringContaining("A delegated child cannot receive reportTo"),
    });
  }),
);

it.effect("resolves a linked owner and follows its chain back to the reporter", () =>
  Effect.gen(function* () {
    const local = EnvironmentId.make("test");
    const peer = EnvironmentId.make("peer");
    const owner = id("worker");
    const threads = threadsWith({ worker: undefined, intermediary: { threadId: owner } });
    const readOwner =
      (reportTo?: ThreadReportTo) => (environmentId: EnvironmentId, threadId: ThreadId) => {
        expect(environmentId).toBe(peer);
        expect(threadId).toBe(owner);
        return Effect.succeed(reportTo === undefined ? {} : { reportTo });
      };
    expect(
      yield* resolve(owner, "worker", threads, "turn", undefined, false, {
        environmentId: peer,
        inspect: readOwner(),
      }),
    ).toEqual({ ok: { threadId: owner, environmentId: peer, on: "turn" } });
    expect(
      yield* resolve(owner, "worker", threads, undefined, undefined, false, {
        environmentId: peer,
        inspect: readOwner({ threadId: id("intermediary"), environmentId: local }),
      }),
    ).toEqual({ error: expect.stringContaining("loop") });
    expect(
      yield* resolve(owner, "worker", threads, undefined, undefined, false, {
        environmentId: peer,
        inspect: () =>
          Effect.fail(
            new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The reportTo owner is archived.",
            }),
          ),
      }),
    ).toEqual({ error: "The reportTo owner is archived." });
  }),
);

it.effect("stores the linked owner's canonical ID", () =>
  Effect.gen(function* () {
    const peer = EnvironmentId.make("peer");
    const owner = id("thread:long-form-owner");
    const shortOwner = id("long-form");
    const result = yield* resolve(
      shortOwner,
      "worker",
      threadsWith({}),
      "never",
      undefined,
      false,
      {
        environmentId: peer,
        inspect: (environmentId, threadId) => {
          expect(environmentId).toBe(peer);
          expect(threadId).toBe(shortOwner);
          return Effect.succeed({ threadId: owner });
        },
      },
    );
    expect(result).toEqual({ ok: { threadId: owner, environmentId: peer, on: "never" } });
  }),
);

it.effect.each(["never", DEFAULT_THREAD_REPORT_ON, "settle", "turn"] as const)(
  "reads back %s and stores the default implicitly",
  (mode) =>
    Effect.gen(function* () {
      const owner = id("owner");
      const result = yield* resolve(owner, "worker", threadsWith({ owner: undefined }), mode);
      expect(result).toEqual({
        ok: {
          threadId: owner,
          ...(mode === DEFAULT_THREAD_REPORT_ON ? {} : { on: mode }),
        },
      });
      if ("ok" in result) expect(reportOnChoiceOf(result.ok)).toBe(mode);
    }),
);

it.effect("scopes a forwarded launch owner to the caller unless a link names another host", () =>
  Effect.gen(function* () {
    const here = EnvironmentId.make("here");
    const caller = id("owner");
    const link = "<t3-thread://v2/here/owner>";
    expect(yield* forwardedLaunchOwner("caller", here, caller)).toBe(link);
    expect(yield* forwardedLaunchOwner("owner", here, undefined)).toBe(link);
    expect(yield* forwardedLaunchOwner(link, EnvironmentId.make("other"), caller)).toBe(link);
    expect((yield* Effect.flip(forwardedLaunchOwner("caller", here, undefined))).code).toBe(
      "invalid_request",
    );
  }),
);
