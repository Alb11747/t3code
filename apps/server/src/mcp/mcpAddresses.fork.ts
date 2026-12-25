import { NodeId, type ScheduledTaskId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  hasThreadLinks,
  parseThreadLinkHref,
  replaceThreadLinks,
  type ThreadLink,
} from "@t3tools/shared/threadLinks";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";

import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import {
  ambiguousMessage,
  decodeFully,
  decodeOnce,
  findNearMiss,
  nearMissHint,
  shortIdPrefix,
  trailingIdMatches,
  trailingIdToken,
} from "./shortIds.fork.ts";
import { unavailable } from "./threadAccess.ts";

export { trailingIdMatches };

const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

const delegatedTaskThreadPrefix = "thread:delegated-task:";
const delegatedTaskNodePrefix = "node:delegated-task:";
const delegatedTaskItemPrefix = "turn-item:delegated-task:";
const delegatedTaskPrefixes = [
  delegatedTaskThreadPrefix,
  delegatedTaskNodePrefix,
  delegatedTaskItemPrefix,
];

export const exactDelegatedNodeId = (address: string): NodeId | undefined => {
  if (address.startsWith(delegatedTaskNodePrefix)) return NodeId.make(address);
  if (address.startsWith(delegatedTaskItemPrefix))
    return NodeId.make(delegatedTaskNodePrefix + address.slice(delegatedTaskItemPrefix.length));
  return undefined;
};

export const prefixlessDelegatedThreadId = (address: string): ThreadId | undefined =>
  address.startsWith("delegated-task:") ? ThreadId.make(`thread:${address}`) : undefined;

export const readThreadAddressLink = (address: string) => {
  if (!hasThreadLinks(address)) return undefined;
  const bare = parseThreadLinkHref(address);
  if (bare !== null) return bare;
  const links: ThreadLink[] = [];
  replaceThreadLinks(address, (link) => {
    links.push(link);
    return undefined;
  });
  return links.length === 1 ? links[0] : undefined;
};

export const delegatedTaskAddresses = (address: string, kind: "thread" | "node") => {
  const prefix = kind === "thread" ? delegatedTaskThreadPrefix : delegatedTaskNodePrefix;
  const addresses = new Set<string>();
  let decoded = address;
  for (let pass = 0; pass < 4; pass++) {
    for (const source of delegatedTaskPrefixes) {
      if (!decoded.startsWith(source)) continue;
      const suffix = decoded.slice(source.length);
      if (!suffix || !suffix.isWellFormed()) continue;
      // The command ID can contain escapes of its own. Keep those as candidate spellings.
      addresses.add(prefix + suffix);
      addresses.add(prefix + encodeURIComponent(suffix));
    }
    const next = decodeOnce(decoded);
    if (next === decoded) break;
    decoded = next;
  }
  return [...addresses];
};

type ScheduledTaskLike = { readonly id: ScheduledTaskId; readonly title?: string };

const scheduledTaskCandidate = (task: ScheduledTaskLike) => ({ id: task.id, title: task.title });

export const findScheduledTask = <Task extends ScheduledTaskLike>(
  tasks: ReadonlyArray<Task>,
  address: ScheduledTaskId,
) => {
  const exact = tasks.find((task) => task.id === address);
  if (exact !== undefined) return Effect.succeed(exact);
  const decoded = decodeFully(address);
  const matches = tasks.filter(
    (task) =>
      task.id === decoded ||
      task.id === `scheduled-task:${decoded}` ||
      trailingIdMatches(address, task.id),
  );
  return matches.length <= 1
    ? Effect.succeed(matches[0])
    : Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: ambiguousMessage(address, "scheduled task", matches.map(scheduledTaskCandidate)),
        }),
      );
};

/** " Did you mean …?" for a scheduled task address that matched nothing, or "". */
export const scheduledTaskNearMiss = (
  tasks: ReadonlyArray<ScheduledTaskLike>,
  address: ScheduledTaskId,
) => {
  const nearMiss = findNearMiss(address, tasks.map(scheduledTaskCandidate));
  return nearMiss === undefined ? "" : nearMissHint(nearMiss);
};

/**
 * The T3 thread-id parameters tools take. Listed, not matched by name: `reviewThreadId` names a
 * forge review conversation, which must reach the forge as given.
 */
export const THREAD_ID_PARAMETERS: ReadonlySet<string> = new Set([
  "threadId",
  "targetThreadId",
  "senderThreadId",
  "currentThreadId",
  "parentThreadId",
  "childThreadId",
]);

/** Resolve alternate thread addresses before authorizing or acting on the target. */
export const resolveThreadAddresses = Effect.fn("mcp.resolveThreadAddresses")(function* <P>(
  params: P,
) {
  if (!Predicate.isObject(params)) return params;
  let resolved: Record<string, unknown> | undefined;
  for (const [key, value] of Object.entries(params)) {
    if (!THREAD_ID_PARAMETERS.has(key) || typeof value !== "string") continue;
    const link = readThreadAddressLink(value);
    if (link !== undefined) {
      if (link.environmentId !== null) {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        if (scope.environmentId !== link.environmentId) {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message:
              "This tool takes a thread on the current environment. Run the tool in the link's environment.",
          });
        }
      }
      resolved = { ...(resolved ?? params), [key]: link.threadId };
      continue;
    }

    const address = value;
    const restoredId = prefixlessDelegatedThreadId(address);
    const decoded = decodeFully(address);
    const isTaskHandle =
      decoded.startsWith(delegatedTaskNodePrefix) || decoded.startsWith(delegatedTaskItemPrefix);
    const alternates = isTaskHandle ? [] : delegatedTaskAddresses(address, "thread");
    const search = shortIdPrefix(address);
    const hasAlternate = decoded !== address || alternates.some((id) => id !== address);
    if (search === null && restoredId === undefined && !hasAlternate && !isTaskHandle) continue;
    // Toolkits that never read threads do not provide the service; their ids stay as given.
    const threads = yield* Effect.serviceOption(ThreadManagement.ThreadManagementService);
    if (Option.isNone(threads)) return params;
    if (restoredId !== undefined) {
      const identity = yield* threads.value
        .findThreadIdentity(restoredId)
        .pipe(Effect.mapError(unavailable));
      if (identity === null) {
        return yield* new OrchestratorMcpFailure({
          code: "thread_not_found",
          message: `The delegated thread was not found. Check the full ID \`${restoredId}\`.`,
        });
      }
      resolved = { ...(resolved ?? params), [key]: restoredId };
      continue;
    }
    if (hasAlternate || isTaskHandle) {
      const identity = yield* threads.value
        .findThreadIdentity(ThreadId.make(address))
        .pipe(Effect.mapError(unavailable));
      if (identity !== null) {
        resolved = { ...(resolved ?? params), [key]: address };
        continue;
      }
      if (isTaskHandle) {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const owner = scope.thread?.threadId;
        if (owner !== undefined) {
          const loadOwned = (ids: ReadonlyArray<NodeId>) =>
            ids.length === 0
              ? Effect.succeed([])
              : threads.value.getThreadRecords(owner, ["subagents"], { subagentIds: ids }).pipe(
                  Effect.mapError(unavailable),
                  Effect.map(({ subagents }) =>
                    subagents.filter(
                      (task) =>
                        task.origin === "app_owned" &&
                        task.threadId === owner &&
                        ids.includes(task.id),
                    ),
                  ),
                );
          const exactNodeId = exactDelegatedNodeId(address);
          const exact =
            exactNodeId === undefined ? undefined : (yield* loadOwned([exactNodeId]))[0];
          const owned =
            exact !== undefined
              ? [exact]
              : yield* loadOwned(
                  delegatedTaskAddresses(address, "node")
                    .map((id) => NodeId.make(id))
                    .filter((id) => id !== exactNodeId),
                );
          const children = new Set(owned.flatMap((task) => task.childThreadId ?? []));
          if (children.size === 1) {
            resolved = { ...(resolved ?? params), [key]: [...children][0] };
            continue;
          }
        }
        return yield* new OrchestratorMcpFailure({
          code: "thread_not_found",
          message:
            "This address does not identify a single local delegate you started. Pass the child thread's ID or link.",
        });
      }
      const matches: ThreadId[] = [];
      for (const candidate of new Set([decoded, ...alternates])) {
        if (!candidate || candidate === address || candidate.trim() !== candidate) continue;
        const id = ThreadId.make(candidate);
        const alternate = yield* threads.value
          .findThreadIdentity(id)
          .pipe(Effect.mapError(unavailable));
        if (alternate?.deletedAt === null) matches.push(id);
      }
      if (matches.length > 1) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message:
            "This spelling matches more than one thread. Find its exact id with t3_thread_list or t3_thread_search.",
        });
      }
      if (matches[0] !== undefined) resolved = { ...(resolved ?? params), [key]: matches[0] };
      continue;
    }
    if (search === null) continue;
    // Uniqueness is checked at lookup. Dispatch uses the selected exact ID even if a new prefix match appears.
    const nativeOwner = UUID.test(address)
      ? (yield* McpInvocationContext.McpInvocationContext).thread
      : undefined;
    const contained = yield* threads.value
      .findThreadIdsContaining(search, nativeOwner)
      .pipe(Effect.mapError(unavailable));
    // A thread's own id, even a deleted one's, keeps its meaning: the tool answers for it.
    // Ids compare byte for byte, as every lookup does; another spelling resolves below.
    if (contained.some((row) => !row.nativeMatch && row.threadId === address)) continue;
    const matches = contained
      .filter(
        (row) =>
          !row.nativeMatch && !row.deleted && trailingIdToken(row.threadId).startsWith(search),
      )
      .map((row) => row.threadId);
    if (matches.length > 1) {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: ambiguousMessage(
          value,
          "thread",
          matches.map((id) => ({ id })),
          ({ id }) => `\`${id}\` ${McpInvocationContext.threadLinkFor(scope, ThreadId.make(id))}`,
        ),
      });
    }
    const selected = matches[0] ?? contained.find((row) => row.nativeMatch)?.threadId;
    if (selected !== undefined) resolved = { ...(resolved ?? params), [key]: selected };
  }
  return (resolved ?? params) as P;
});
