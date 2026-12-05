import { NodeId, OrchestratorMcpFailure, type ScheduledTaskId, ThreadId } from "@t3tools/contracts";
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
import { unavailable } from "./threadAccess.ts";

/** Fewer hex digits would make collisions between a busy machine's threads common. */
const SHORT_THREAD_ID_MIN_HEX = 8;
/** Enough to list an ambiguous short id's candidates; a longer prefix narrows the rest. */
const CANDIDATE_LIMIT = 10;
const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

const decode = (text: string) => {
  try {
    return decodeURIComponent(text);
  } catch {
    return text;
  }
};

const decodeFully = (text: string) => decode(decode(decode(text)));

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
    const next = decode(decoded);
    if (next === decoded) break;
    decoded = next;
  }
  return [...addresses];
};

/** The lowercase hex prefix a short id names, or null when the text is not one. */
const shortThreadIdPrefix = (text: string): string | null =>
  text.length >= SHORT_THREAD_ID_MIN_HEX && !/[^0-9a-f]/i.test(text) ? text.toLowerCase() : null;

/** The uuid or hash a thread id ends with, decoded and lowercase. */
const trailingThreadIdToken = (threadId: string): string =>
  decodeFully(threadId).toLowerCase().split(":").at(-1) ?? "";

export const trailingIdMatches = (address: string, storedId: string): boolean => {
  const prefix = shortThreadIdPrefix(address);
  return prefix !== null && trailingThreadIdToken(storedId).startsWith(prefix);
};

export const findScheduledTask = <Task extends { readonly id: ScheduledTaskId }>(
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
          message:
            "This address matches more than one scheduled task. Pass the scheduledTaskId from list_scheduled_tasks.",
        }),
      );
};

/**
 * The T3 thread-id parameters tools take. Listed, not matched by name: `reviewThreadId` names a
 * forge review conversation, which must reach the forge as given.
 */
const THREAD_ID_PARAMETERS = new Set([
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
    const prefix = shortThreadIdPrefix(address);
    const uuid = UUID.test(address) ? address.toLowerCase() : null;
    const search = prefix ?? uuid;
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
    const nativeOwner =
      uuid === null ? undefined : (yield* McpInvocationContext.McpInvocationContext).thread;
    const contained = yield* threads.value
      .findThreadIdsContaining(search, nativeOwner)
      .pipe(Effect.mapError(unavailable));
    // A thread's own id, even a deleted one's, keeps its meaning: the tool answers for it.
    // Ids compare byte for byte, as every lookup does; another spelling resolves below.
    if (contained.some((row) => !row.nativeMatch && row.threadId === address)) continue;
    const matches = contained
      .filter(
        (row) =>
          !row.nativeMatch &&
          !row.deleted &&
          (prefix === null
            ? row.threadId.toLowerCase() === uuid
            : trailingThreadIdToken(row.threadId).startsWith(prefix)),
      )
      .map((row) => row.threadId);
    if (matches.length > 1) {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const listed = matches
        .slice(0, CANDIDATE_LIMIT)
        .map((id) => `- \`${id}\` ${McpInvocationContext.threadLinkFor(scope, id)}`);
      const more = matches.length > CANDIDATE_LIMIT ? "\n- (more not listed)" : "";
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `\`${value}\` matches more than one thread. Pass one of these full IDs:\n${listed.join("\n")}${more}`,
      });
    }
    const selected = matches[0] ?? contained.find((row) => row.nativeMatch)?.threadId;
    if (selected !== undefined) resolved = { ...(resolved ?? params), [key]: selected };
  }
  return (resolved ?? params) as P;
});
