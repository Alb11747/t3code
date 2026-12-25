import { layerTest } from "../orchestration-v2/ThreadStop.fork.testkit.ts";
import { expect, it } from "@effect/vitest";
import { NodeId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { hostedThreadLink } from "@t3tools/shared/threadLinks";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import {
  completedDelegatedTask,
  idleThreadProjection,
  liveThreadShell,
} from "./McpToolAccess.testkit.ts";
import { resolveThreadAddresses } from "./mcpAddresses.fork.ts";
const threadsWith = (overrides: Partial<ThreadManagement.ThreadManagementService["Service"]>) =>
  Layer.effect(
    ThreadManagement.ThreadManagementService,
    ThreadManagement.ThreadManagementService.pipe(
      Effect.map((service) => ({ ...service, ...overrides })),
    ),
  ).pipe(Layer.provide(layerTest), Layer.orDie);

export function runMcpToolAccessForkSuite<E, F, Server>({
  supervisedThreadId,
  supervised,
  fullAccess,
  clientCaller,
  call,
  probeServer,
  shells,
}: {
  supervisedThreadId: ThreadId;
  supervised: McpInvocationContext.McpInvocationScope;
  fullAccess: McpInvocationContext.McpInvocationScope;
  clientCaller: (access: "full-access") => McpInvocationContext.McpInvocationScope;
  call: (
    tool: string,
    scope: McpInvocationContext.McpInvocationScope,
    args: Record<string, unknown>,
  ) => Effect.Effect<string, E, Server>;
  probeServer: (
    threads: Layer.Layer<ThreadManagement.ThreadManagementService>,
  ) => Layer.Layer<Server, F>;
  shells: ReadonlyMap<ThreadId, ReturnType<typeof liveThreadShell>>;
}) {
  // Each resolved id names a full-access thread, so a supervised caller is
  // refused exactly when the check saw the full id; an unresolved id reaches the handler as missing.
  const delegatedId = ThreadId.make(
    "thread:delegated-task:command%3Amcp%3Ab362d26a-62cf-4fd7-992d-37d7b53b6132%3Adelegate-task%3A60114142-4ad8-4dea-90ab-bd290cf71bee",
  );
  const ownedTask = NodeId.make(delegatedId.replace(/^thread:/, "node:"));
  const literalTaskLikeId = ThreadId.make("node:delegated-task:literal");
  const archivedLaunchId = ThreadId.make(
    "mcp:launch:5df7ed4e963ae24b4b373194a21939564ff761319eda72",
  );
  // A deleted web thread whose whole id is the delegated thread's trailing uuid.
  const deletedWebId = ThreadId.make("60114142-4ad8-4dea-90ab-bd290cf71bee");
  const webId = ThreadId.make("a1234567-5b2d-4f61-8a0e-9876543210ab");
  const uuidTailThreadId = ThreadId.make("mcp:9876543210ab");
  const labelId = ThreadId.make("review-acme-9876543210ab");
  const ownNativeId = "a1a20822-0000-4000-8000-000000000001";
  const twinIds = [
    ThreadId.make("mcp:abcdef12-0000-4000-8000-000000000001"),
    ThreadId.make("mcp:abcdef12-0000-4000-8000-000000000002"),
  ];
  const shortIdShells = new Map([
    ...shells,
    [delegatedId, liveThreadShell(delegatedId)],
    [literalTaskLikeId, liveThreadShell(literalTaskLikeId)],
    [
      archivedLaunchId,
      {
        ...liveThreadShell(archivedLaunchId),
        archivedAt: liveThreadShell(archivedLaunchId).updatedAt,
      },
    ],
    [webId, liveThreadShell(webId)],
    [uuidTailThreadId, liveThreadShell(uuidTailThreadId)],
    [labelId, liveThreadShell(labelId)],
    ...twinIds.map((id) => [id, liveThreadShell(id)] as const),
  ]);
  const shortIdThreads = threadsWith({
    getThreadShell: (threadId) => Effect.succeed(shortIdShells.get(threadId) ?? null),
    findThreadIdentity: (id) =>
      Effect.succeed(
        id === deletedWebId
          ? { deletedAt: shortIdShells.get(delegatedId)!.updatedAt }
          : (shortIdShells.get(id) ?? null),
      ),
    findThreadIdsContaining: (hex, nativeOwner) =>
      Effect.succeed([
        ...[...shortIdShells.keys(), deletedWebId]
          .filter((id) =>
            id
              .toLowerCase()
              .split(/:|%3a|%253a/)
              .some((segment) => segment.startsWith(hex)),
          )
          .map((threadId) => ({ threadId, deleted: threadId === deletedWebId })),
        ...(hex === ownNativeId && nativeOwner?.threadId === supervisedThreadId
          ? [{ threadId: supervisedThreadId, deleted: false, nativeMatch: true as const }]
          : []),
      ]),
    getThreadRecords: (id) =>
      Effect.succeed({
        ...idleThreadProjection(liveThreadShell(id)),
        subagents:
          id === supervisedThreadId
            ? [
                {
                  ...completedDelegatedTask(liveThreadShell(supervisedThreadId), "owned"),
                  id: ownedTask,
                  threadId: supervisedThreadId,
                  origin: "app_owned",
                  childThreadId: delegatedId,
                },
              ]
            : [],
      }),
  });

  it.effect.each([
    ["a unique short id", "60114142", "runtime_mode_escalation_denied"],
    ["an unrelated label", "unrelated-60114142", "ran"],
    ["a decoded delegate id", decodeURIComponent(delegatedId), "runtime_mode_escalation_denied"],
    ["an encoded full id", encodeURIComponent(delegatedId), "runtime_mode_escalation_denied"],
    ["an owned node handle", ownedTask, "runtime_mode_escalation_denied"],
    [
      "a decoded owned node handle",
      decodeURIComponent(ownedTask),
      "runtime_mode_escalation_denied",
    ],
    ["an exact ID shaped like a task handle", literalTaskLikeId, "runtime_mode_escalation_denied"],
    [
      "an owned turn-item handle",
      ownedTask.replace(/^node:/, "turn-item:"),
      "runtime_mode_escalation_denied",
    ],
    [
      "a Markdown link",
      `[Review](t3-thread://v1/${delegatedId})`,
      "runtime_mode_escalation_denied",
    ],
    ["a hyphenated and escaped prefix", "60114142-4ad8%2D4dea", "ran"],
    ["a hyphenated prefix", "60114142-4ad8-4dea", "runtime_mode_escalation_denied"],
    [
      "the whole trailing uuid of an id",
      twinIds[0]!.slice("mcp:".length),
      "runtime_mode_escalation_denied",
    ],
    ["an archived thread's hash prefix", "5DF7ED4E96", "runtime_mode_escalation_denied"],
    ["an ambiguous short id", "abcdef12", "invalid_request"],
    ["a uuid that is not the trailing one", "b362d26a", "ran"],
    ["a prefix of no thread", "0123abcd", "ran"],
    ["a deleted thread's own full id", deletedWebId, "ran"],
    ["another spelling of a full id", webId.toUpperCase(), "runtime_mode_escalation_denied"],
  ] as const)("resolves %s before checking it", ([, threadId, expected]) =>
    call("writes_threads", supervised, { threadId }).pipe(
      Effect.map((outcome) => expect(outcome).toBe(expected)),
      Effect.provide(probeServer(shortIdThreads)),
    ),
  );

  it.effect.each([
    ["another thread", fullAccess, ownedTask],
    ["a client without a thread", clientCaller("full-access"), ownedTask],
    ["another thread (turn item)", fullAccess, ownedTask.replace(/^node:/, "turn-item:")],
    [
      "a client without a thread (turn item)",
      clientCaller("full-access"),
      ownedTask.replace(/^node:/, "turn-item:"),
    ],
  ] as const)("refuses to resolve a delegate handle for %s", ([, scope, threadId]) =>
    call("writes_threads", scope, { threadId }).pipe(
      Effect.map((outcome) => expect(outcome).toBe("thread_not_found")),
      Effect.provide(probeServer(shortIdThreads)),
    ),
  );

  it.effect("prefers exact owned node and turn-item handles over another delegate", () => {
    const parent = liveThreadShell(supervisedThreadId);
    const tasks = [
      completedDelegatedTask(parent, "example:key"),
      completedDelegatedTask(parent, "example%3Akey"),
    ];
    const queried: Array<ReadonlyArray<NodeId>> = [];
    return Effect.gen(function* () {
      for (const task of tasks) {
        for (const threadId of [task.id, task.id.replace(/^node:/, "turn-item:")]) {
          const resolved = yield* resolveThreadAddresses({ threadId });
          expect(resolved.threadId).toBe(task.childThreadId);
        }
      }
      expect(queried).toEqual(tasks.flatMap((task) => [[task.id], [task.id]]));
    }).pipe(
      Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
      Effect.provide(
        threadsWith({
          findThreadIdentity: () => Effect.succeed(null),
          getThreadRecords: (_id, _fields, filter) =>
            Effect.sync(() => {
              const ids = filter?.subagentIds ?? [];
              queried.push(ids);
              return {
                ...idleThreadProjection(parent),
                subagents: tasks.filter((task) => ids.includes(task.id)),
              };
            }),
        }),
      ),
    );
  });

  it.effect.each([webId, labelId])(
    "preserves exact thread ID %s ahead of a tail match",
    (threadId) =>
      resolveThreadAddresses({ threadId }).pipe(
        Effect.map((params) => expect(params.threadId).toBe(threadId)),
        Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
        Effect.provide(shortIdThreads),
      ),
  );

  it.effect("keeps the exact ID inside a hosted link that looks like a short ID", () => {
    const threadId = ThreadId.make("60114142");
    return resolveThreadAddresses({
      threadId: hostedThreadLink({ environmentId: supervised.environmentId, threadId }),
    }).pipe(
      Effect.map((params) => expect(params.threadId).toBe(threadId)),
      Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
      Effect.provide(shortIdThreads),
    );
  });

  it.effect("resolves the caller's provider session UUID to its T3 thread", () =>
    resolveThreadAddresses({ threadId: ownNativeId }).pipe(
      Effect.map((params) => expect(params.threadId).toBe(supervisedThreadId)),
      Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
      Effect.provide(shortIdThreads),
    ),
  );

  it.effect("lists an ambiguous short id's threads with their links", () =>
    resolveThreadAddresses({ threadId: "abcdef12" }).pipe(
      Effect.flip,
      Effect.map((error) => {
        expect(error.code).toBe("invalid_request");
        for (const id of twinIds) {
          expect(error.message).toContain(
            `\`${id}\` ${McpInvocationContext.threadLinkFor(supervised, id)}`,
          );
        }
      }),
      Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
      Effect.provide(shortIdThreads),
    ),
  );
}
