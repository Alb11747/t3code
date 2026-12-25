import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";

import { ServerEnvironment } from "../environment/ServerEnvironment.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { ProjectService } from "../project/ProjectService.ts";
import { readThreadAddressLink, THREAD_ID_PARAMETERS } from "./mcpAddresses.fork.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
// Type only: the issues toolkit imports services this module must not load.
import type { IssueProjectNotFoundError } from "./toolkits/issues/tools.ts";
import {
  ambiguousMessage,
  findNearMiss,
  type IdCandidate,
  nearMissHint,
  resolveShortId,
  shortIdPrefix,
} from "./shortIds.fork.ts";

/**
 * Short IDs for the ID kinds other than threads (see shortIds.fork.ts for the rules). Runs on the
 * environment that serves the call, so a forwarded call is matched against the peer's own IDs.
 * Threads and delegated tasks resolve in mcpAddresses.fork.ts and OrchestratorMcpService; scheduled
 * tasks in `findScheduledTask`.
 */

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

/**
 * Candidate lookups only add a resolution or a hint, so one that fails leaves the address as given
 * (the tool then reports it as before) and logs why. Interruption still propagates.
 */
const bestEffort =
  <B>(what: string, fallback: B) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A | B, never, R> =>
    effect.pipe(
      Effect.catchCause((cause) =>
        Cause.hasInterrupts(cause)
          ? Effect.interrupt
          : (Cause.hasDies(cause) ? Effect.logError : Effect.logWarning)(
              `Short-ID ${what} lookup failed; using the address as given.`,
              cause,
            ).pipe(Effect.as(fallback)),
      ),
    );

/**
 * This environment and the linked ones, read from storage without asking any peer. Empty when
 * the toolkit has no environment services (tests, outside clients without links).
 */
const environmentCandidates = Effect.fn("mcp.environmentCandidates")(function* () {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const environment = yield* Effect.serviceOption(ServerEnvironment);
  const label = Option.isNone(environment)
    ? undefined
    : yield* environment.value.getDescriptor.pipe(
        Effect.map((descriptor) => descriptor.label),
        bestEffort("environment label", undefined),
      );
  const links = yield* Effect.serviceOption(PeerLinks.PeerLinks);
  const linked = Option.isNone(links)
    ? []
    : yield* links.value.names.pipe(bestEffort("linked environment", []));
  return [
    { id: scope.environmentId, label },
    ...linked.map((link) => ({ id: link.environmentId, label: link.label })),
  ] satisfies ReadonlyArray<IdCandidate>;
});

/**
 * An environment's ID from its ID, a short ID or its label. `hint` fails an address that names
 * no environment with a "did you mean" when exactly one is close; without it, or without a near
 * miss, the address is returned as given and its tool reports it as before.
 */
export const resolveEnvironmentAddress = Effect.fn("mcp.resolveEnvironmentAddress")(function* (
  address: EnvironmentId,
  options: { readonly hint: boolean },
) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  if (address === scope.environmentId) return address;
  const candidates = yield* environmentCandidates();
  const resolution = resolveShortId(address, candidates);
  switch (resolution.type) {
    case "exact":
    case "unique":
      return EnvironmentId.make(resolution.candidate.id);
    case "ambiguous":
      return yield* invalid(ambiguousMessage(address, "environment", resolution.candidates));
    case "none": {
      const nearMiss = options.hint ? findNearMiss(address, candidates) : undefined;
      if (nearMiss === undefined) return address;
      return yield* invalid(
        `\`${address}\` is not this environment or a linked one.${nearMissHint(nearMiss)} t3_environment_links lists the linked ones.`,
      );
    }
  }
});

const projectCandidates = Effect.fn("mcp.projectCandidates")(
  function* () {
    const projects = yield* Effect.serviceOption(ProjectService);
    if (Option.isNone(projects)) return [];
    const shells = yield* projects.value.listShells();
    return shells.map((shell): IdCandidate => ({ id: shell.id, title: shell.title }));
  },
  bestEffort("project", [] as ReadonlyArray<IdCandidate>),
);

const projectExists = Effect.fn("mcp.projectExists")(
  function* (projectId: ProjectId) {
    const projects = yield* Effect.serviceOption(ProjectService);
    if (Option.isNone(projects)) return true;
    return Option.isSome(yield* projects.value.getShell(projectId));
  },
  bestEffort("project", true),
);

/**
 * A project's ID from its ID or a short ID. Only hex text can be a short ID, so other addresses
 * reach the tool without a lookup here.
 */
const resolveProjectAddress = Effect.fn("mcp.resolveProjectAddress")(function* (
  address: ProjectId,
) {
  if (shortIdPrefix(address) === null || (yield* projectExists(address))) return address;
  const resolution = resolveShortId(address, yield* projectCandidates());
  switch (resolution.type) {
    case "exact":
    case "unique":
      return ProjectId.make(resolution.candidate.id);
    case "ambiguous":
      return yield* invalid(ambiguousMessage(address, "project", resolution.candidates));
    case "none":
      return address;
  }
});

/** Tools whose projectId only filters a listing: an unknown project lists nothing, as before. */
const PROJECT_FILTER_TOOLS = new Set([
  "t3_thread_search",
  "t3_message_search",
  "list_scheduled_tasks",
]);
/** Tools whose environmentId may name a machine not linked yet, or only answer `removed: false`. */
const ENVIRONMENT_RESOLVE_ONLY_TOOLS = new Set(["t3_environment_unlink", "t3_thread_handoff"]);

/**
 * Run fields. A run ID is `run:thread:<thread>:ordinal:<n>`, so its trailing token is a small
 * number shared by every thread; a run's short form is its ordinal (`7` or `ordinal:7`) within the
 * tool's thread instead. No "did you mean" for runs: a thread's run IDs differ only in the ordinal,
 * so a typo is as close to several runs as to one.
 */
const RUN_ID_PARAMETERS = ["runId", "queuedRunId", "beforeRunId", "targetRunId"] as const;
const RUN_ORDINAL = /^(?:ordinal:)?(\d+)$/;

const runIdForOrdinal = (threadId: string, ordinal: string) =>
  `run:thread:${encodeURIComponent(threadId)}:ordinal:${encodeURIComponent(ordinal)}`;

const withField = (
  record: Record<string, unknown>,
  key: string,
  value: unknown,
): Record<string, unknown> => (record[key] === value ? record : { ...record, [key]: value });

/** A target's `environmentId` resolved like any other; a typo with one close match fails. */
const resolveTargetEnvironment = Effect.fn("mcp.resolveTargetEnvironment")(function* (
  target: Record<string, unknown>,
) {
  if (typeof target.environmentId !== "string") return target;
  const environmentId = yield* resolveEnvironmentAddress(EnvironmentId.make(target.environmentId), {
    hint: true,
  });
  return withField(target, "environmentId", environmentId);
});

/**
 * Resolve project, environment and run short IDs in a tool's parameters before its handler runs.
 * Thread parameters must already be resolved, since run ordinals are read against them.
 */
export const resolveIdAddresses = Effect.fn("mcp.resolveIdAddresses")(function* <P>(
  tool: string,
  params: P,
) {
  if (!Predicate.isObject(params)) return params;
  let next = params as Record<string, unknown>;

  // Routed tools have their `environmentId` resolved and removed before the handler; what is
  // left here names an environment some other way.
  for (const key of ["environmentId", "reportToEnvironmentId"] as const) {
    const value = next[key];
    if (typeof value !== "string" || tool === "t3_environment_link") continue;
    const hint = !(key === "environmentId" && ENVIRONMENT_RESOLVE_ONLY_TOOLS.has(tool));
    next = withField(
      next,
      key,
      yield* resolveEnvironmentAddress(EnvironmentId.make(value), { hint }),
    );
  }
  const scope = yield* McpInvocationContext.McpInvocationContext;
  let remoteTarget = false;
  if (Predicate.isObject(next.target)) {
    const target = yield* resolveTargetEnvironment(next.target);
    remoteTarget =
      typeof target.environmentId === "string" && target.environmentId !== scope.environmentId;
    next = withField(next, "target", target);
  }
  // create_threads creates every thread here, so a target naming another environment would
  // silently start locally. Its `target.projectId` stays as given: the threads inherit the
  // caller's project and ignore it by design, so resolving it could only fail.
  if (tool === "create_threads" && Array.isArray(next.threads)) {
    for (const request of next.threads) {
      if (!Predicate.isObject(request) || !Predicate.isObject(request.target)) continue;
      const { environmentId } = yield* resolveTargetEnvironment(request.target);
      if (typeof environmentId === "string" && environmentId !== scope.environmentId) {
        return yield* invalid(
          "create_threads creates threads in this environment. For a linked one, use t3_thread_launch with its environmentId; t3_environment_links lists them.",
        );
      }
    }
  }

  if (typeof next.projectId === "string") {
    next = withField(
      next,
      "projectId",
      yield* resolveProjectAddress(ProjectId.make(next.projectId)),
    );
  }
  // A remote target's project is the peer's, which resolves it there.
  for (const key of remoteTarget ? ["familyTarget"] : ["target", "familyTarget"]) {
    const nested = next[key];
    if (!Predicate.isObject(nested) || typeof nested.projectId !== "string") continue;
    const projectId = yield* resolveProjectAddress(ProjectId.make(nested.projectId));
    next = withField(next, key, withField(nested, "projectId", projectId));
  }

  // `t3_workflow*` runs are workflow-engine runs, another kind.
  if (!tool.startsWith("t3_workflow")) {
    const threadId =
      typeof next.threadId === "string" && readThreadAddressLink(next.threadId) === undefined
        ? next.threadId
        : scope.thread?.threadId;
    const runOf = (value: unknown) => {
      const ordinal = typeof value === "string" ? RUN_ORDINAL.exec(value)?.[1] : undefined;
      return ordinal === undefined || threadId === undefined
        ? value
        : runIdForOrdinal(threadId, ordinal);
    };
    for (const key of RUN_ID_PARAMETERS) next = withField(next, key, runOf(next[key]));
    if (Predicate.isObject(next.sourcePoint)) {
      next = withField(
        next,
        "sourcePoint",
        withField(next.sourcePoint, "runId", runOf(next.sourcePoint.runId)),
      );
    }
  }
  return next as P;
});

// Scans every live thread ID, but only after a thread_not_found failure.
const threadNearMiss = Effect.fn("mcp.threadNearMiss")(
  function* (params: Record<string, unknown>) {
    const threads = yield* Effect.serviceOption(ThreadManagement.ThreadManagementService);
    if (Option.isNone(threads)) return undefined;
    for (const [key, value] of Object.entries(params)) {
      if (!THREAD_ID_PARAMETERS.has(key) || typeof value !== "string") continue;
      if (readThreadAddressLink(value) !== undefined) continue;
      if ((yield* threads.value.findThreadIdentity(ThreadId.make(value))) !== null) continue;
      const hints = yield* threads.value.listThreadIdHints();
      const nearMiss = findNearMiss(
        value,
        hints.map((hint) => ({ id: hint.threadId, title: hint.title, archived: hint.archived })),
      );
      if (nearMiss !== undefined) return nearMiss;
    }
    return undefined;
  },
  bestEffort("thread", undefined as IdCandidate | undefined),
);

const PROJECT_NOT_FOUND = /\bproject\b.*\bnot found\b/i;

const projectNearMiss = Effect.fn("mcp.projectNearMiss")(
  function* (tool: string, params: Record<string, unknown>) {
    if (PROJECT_FILTER_TOOLS.has(tool)) return undefined;
    const addresses = [
      params.projectId,
      Predicate.isObject(params.target) ? params.target.projectId : undefined,
    ];
    for (const address of addresses) {
      if (typeof address !== "string" || (yield* projectExists(ProjectId.make(address)))) continue;
      const nearMiss = findNearMiss(address, yield* projectCandidates());
      if (nearMiss !== undefined) return nearMiss;
    }
    return undefined;
  },
  bestEffort("project", undefined as IdCandidate | undefined),
);

const isIssueProjectNotFound = (error: unknown): error is IssueProjectNotFoundError =>
  Predicate.isTagged(error, "IssueProjectNotFoundError");

/** Failures `withNearMissHints` may add to. */
export const isHintableFailure = (
  error: unknown,
): error is OrchestratorMcpFailure | IssueProjectNotFoundError =>
  Predicate.isTagged(error, "OrchestratorMcpFailure") || isIssueProjectNotFound(error);

const PROJECT_FORMS_HINT =
  " t3_project_list lists projects; pass a full project ID or 8+ hex digits from its end.";

/**
 * The issue tools name a project that does not exist the same way as one without a tracker. When
 * no project has that ID, the failure says so and offers the one close project, or where to look.
 * It becomes an OrchestratorMcpFailure, which every issue tool's failure schema accepts.
 */
const issueProjectHint = Effect.fn("mcp.issueProjectHint")(function* (
  error: IssueProjectNotFoundError,
) {
  if (yield* projectExists(ProjectId.make(error.projectId))) return yield* error;
  const nearMiss = findNearMiss(error.projectId, yield* projectCandidates());
  return yield* new OrchestratorMcpFailure({
    code: "invalid_request",
    message: `Project ${error.projectId} was not found.${
      nearMiss === undefined ? PROJECT_FORMS_HINT : nearMissHint(nearMiss)
    }`,
  });
});

/**
 * A failed lookup gains a "did you mean" naming the one ID close to an address the call passed:
 * a live or archived thread for `thread_not_found`, a project for a failure saying the project
 * was not found. Only after the lookup failed; never resolves anything.
 */
export const withNearMissHints = Effect.fn("mcp.withNearMissHints")(function* (
  tool: string,
  params: unknown,
  error: OrchestratorMcpFailure | IssueProjectNotFoundError,
) {
  if (isIssueProjectNotFound(error)) return yield* issueProjectHint(error);
  if (!Predicate.isObject(params)) return yield* error;
  const nearMiss =
    error.code === "thread_not_found"
      ? yield* threadNearMiss(params)
      : PROJECT_NOT_FOUND.test(error.message)
        ? yield* projectNearMiss(tool, params)
        : undefined;
  if (nearMiss === undefined) return yield* error;
  return yield* new OrchestratorMcpFailure({
    code: error.code,
    message: `${error.message}${nearMissHint(nearMiss)}`,
  });
});
