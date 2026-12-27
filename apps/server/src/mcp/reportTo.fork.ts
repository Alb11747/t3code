// Fork: resolving and showing a thread's `reportTo` owner for MCP tools.
import {
  DEFAULT_THREAD_REPORT_ON,
  type ThreadReportTo,
} from "@t3tools/contracts/threadReportTo.fork";
import {
  OrchestratorMcpFailure,
  type OrchestratorMcpReportOnChoice,
} from "@t3tools/contracts/orchestratorMcp";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";

import { formatThreadLink } from "@t3tools/shared/threadLinks";
import type { PeerForwarding } from "../peer/PeerForwarding.ts";
import { PeerReportToTool } from "../peer/reportToProtocol.fork.ts";
import { isReportToRecipient } from "../orchestration-v2/DispatchModeLimit.ts";
import { readThreadAddressLink } from "./mcpAddresses.fork.ts";
import { assertSameLink } from "./linkOrigin.ts";
import { assertTargetWithinLimits, type Caller } from "./threadAccess.ts";

/** Longer owner chains are refused; they are almost surely a mistake and cost a read per link. */
const MAX_CHAIN = 16;
const CALLER_ALIASES: ReadonlySet<string> = new Set(["caller", "current", "self"]);

type OwnerShell = Pick<
  OrchestrationV2ThreadShell,
  | "id"
  | "reportTo"
  | "archivedAt"
  | "deletedAt"
  | "runtimeMode"
  | "interactionMode"
  | "linkOrigin"
  | "lineage"
  | "delegatedFrom"
>;

type ReportToCaller = Pick<Caller, "scope" | "limits"> & {
  readonly caller: Pick<OrchestrationV2ThreadShell, "linkOrigin"> | undefined;
};

interface ThreadReader {
  readonly getThreadShell: (
    threadId: ThreadId,
  ) => Effect.Effect<OwnerShell | null | undefined, { readonly _tag: string }>;
}

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

/**
 * The stored reportTo for an agent's `reportTo` and `reportOn`. "caller" names the calling thread.
 * The owner must be a live thread, and the chain from it must never come back to the reporter,
 * or two threads would wake each other forever.
 */
export const resolveReportTo = Effect.fn("mcp.resolveReportTo")(function* (input: {
  readonly reportTo: string;
  readonly reportOn: OrchestratorMcpReportOnChoice | undefined;
  readonly ownerEnvironmentId?: EnvironmentId | undefined;
  readonly inspectPeerOwner?: (
    environmentId: EnvironmentId,
    threadId: ThreadId,
  ) => Effect.Effect<
    {
      readonly threadId?: ThreadId | undefined;
      readonly reportTo?: ThreadReportTo | undefined;
    },
    OrchestratorMcpFailure
  >;
  readonly callerThreadId: ThreadId | undefined;
  readonly caller: ReportToCaller;
  /** The thread that will report; absent for one not created yet. */
  readonly threadId: ThreadId | undefined;
  readonly threads: ThreadReader;
}) {
  const localEnvironment = input.caller.scope.environmentId;
  const address = readThreadAddressLink(input.reportTo);
  const ownerId = CALLER_ALIASES.has(input.reportTo)
    ? input.callerThreadId
    : (address?.threadId ?? (input.reportTo as ThreadId));
  if (ownerId === undefined)
    return yield* invalid('reportTo "caller" needs a calling thread; pass a thread id instead.');
  const ownerEnvironment = input.ownerEnvironmentId ?? address?.environmentId ?? localEnvironment;
  if (CALLER_ALIASES.has(input.reportTo) && ownerEnvironment !== localEnvironment)
    return yield* invalid(
      "Use the owner thread id or link to name a thread on another environment.",
    );
  if (address?.environmentId != null && ownerEnvironment !== address.environmentId)
    return yield* invalid(
      "The reportTo link and reportToEnvironmentId name different environments.",
    );
  const seen = new Set<string>();
  let canonicalOwnerId = ownerId;
  let current: ThreadReportTo | undefined = { threadId: ownerId, environmentId: ownerEnvironment };
  for (let depth = 0; current !== undefined; depth += 1) {
    if (depth >= MAX_CHAIN) return yield* invalid("The reportTo chain is too long.");
    const currentId: ThreadId = current.threadId;
    const environmentId: EnvironmentId = current.environmentId ?? localEnvironment;
    const key = `${encodeURIComponent(environmentId)}:${currentId}`;
    if (seen.has(key) || (environmentId === localEnvironment && currentId === input.threadId))
      return yield* invalid(
        depth === 0 ? "A thread cannot report to itself." : "reportTo would form a loop.",
      );
    seen.add(key);
    if (environmentId !== localEnvironment) {
      if (input.inspectPeerOwner === undefined) {
        if (depth > 0) break;
        return yield* invalid("Set a linked reportTo owner with t3_thread_configure.");
      }
      const inspected: {
        readonly threadId?: ThreadId | undefined;
        readonly reportTo?: ThreadReportTo | undefined;
      } = yield* input.inspectPeerOwner(environmentId, currentId);
      if (inspected.threadId !== undefined && inspected.threadId !== currentId) {
        const canonicalKey = `${encodeURIComponent(environmentId)}:${inspected.threadId}`;
        if (seen.has(canonicalKey)) return yield* invalid("reportTo would form a loop.");
        seen.add(canonicalKey);
        if (depth === 0) canonicalOwnerId = inspected.threadId;
      }
      const next: ThreadReportTo | undefined = inspected.reportTo;
      current =
        next === undefined
          ? undefined
          : { ...next, environmentId: next.environmentId ?? environmentId };
      continue;
    }
    const thread: OwnerShell | null | undefined = yield* input.threads
      .getThreadShell(currentId)
      .pipe(Effect.mapError(() => invalid("The reportTo thread could not be read.")));
    if (depth === 0 && (thread == null || thread.deletedAt !== null))
      return yield* invalid(`reportTo thread ${currentId} was not found in this environment.`);
    // A deleted thread further up ends the chain; it can no longer lead back here.
    if (thread == null || thread.deletedAt !== null) break;
    if (depth === 0 && thread.archivedAt !== null)
      return yield* invalid(`reportTo thread ${currentId} is archived.`);
    if (depth === 0) {
      yield* assertSameLink(input.caller, thread);
      yield* assertTargetWithinLimits(input.caller.limits, thread);
      if (!isReportToRecipient(thread)) {
        return yield* invalid("A delegated child cannot receive reportTo notices.");
      }
    }
    current = thread.reportTo ?? undefined;
  }
  return {
    threadId: canonicalOwnerId,
    ...(ownerEnvironment === localEnvironment ? {} : { environmentId: ownerEnvironment }),
    ...(input.reportOn === undefined || input.reportOn === DEFAULT_THREAD_REPORT_ON
      ? {}
      : { on: input.reportOn }),
  } satisfies ThreadReportTo;
});

export const reportOnChoiceOf = (reportTo: ThreadReportTo): OrchestratorMcpReportOnChoice =>
  reportTo.on ?? DEFAULT_THREAD_REPORT_ON;

// Scope relative addresses before crossing the link, including legacy links without an environment.
export const forwardedLaunchOwner = (
  reportTo: string,
  environmentId: EnvironmentId,
  callerId: ThreadId | undefined,
) => {
  const link = readThreadAddressLink(reportTo);
  const threadId = CALLER_ALIASES.has(reportTo)
    ? callerId
    : (link?.threadId ?? (reportTo as ThreadId));
  return threadId === undefined
    ? Effect.fail(invalid('reportTo "caller" needs a calling thread; pass a thread id instead.'))
    : Effect.succeed(
        formatThreadLink({ environmentId: link?.environmentId ?? environmentId, threadId }),
      );
};

export const launchOwnerInspector =
  (
    forwarding: PeerForwarding["Service"] | undefined,
    scope: Caller["scope"],
    modes: Pick<OrchestrationV2ThreadShell, "runtimeMode" | "interactionMode">,
    reportOn: OrchestratorMcpReportOnChoice | undefined,
  ) =>
  (environmentId: EnvironmentId, threadId: ThreadId) =>
    forwarding === undefined
      ? Effect.fail(invalid("Linked reporting is unavailable. No thread was created."))
      : forwarding.call(scope, PeerReportToTool, environmentId, {
          threadId,
          ...(reportOn === "never" ? {} : { reporterModes: modes }),
        });
