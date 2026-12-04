// Fork: resolving and showing a thread's `reportTo` owner for MCP tools.
import {
  OrchestratorMcpFailure,
  type OrchestrationV2ThreadShell,
  type OrchestratorMcpReportOnChoice,
  type ThreadId,
  type ThreadReportTo,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { isReportToRecipient } from "../orchestration-v2/DispatchModeLimit.ts";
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
 * The owner must be a live thread in this environment, and the chain from it must never come back
 * to `threadId`, or two threads would wake each other forever.
 */
export const resolveReportTo = Effect.fn("mcp.resolveReportTo")(function* (input: {
  readonly reportTo: string;
  readonly reportOn: OrchestratorMcpReportOnChoice | undefined;
  readonly callerThreadId: ThreadId | undefined;
  readonly caller: ReportToCaller;
  /** The thread that will report; absent for one not created yet. */
  readonly threadId: ThreadId | undefined;
  readonly threads: ThreadReader;
}) {
  const ownerId =
    // Agents also say "current" or "self" for the calling thread.
    CALLER_ALIASES.has(input.reportTo) ? input.callerThreadId : (input.reportTo as ThreadId);
  if (ownerId === undefined)
    return yield* invalid('reportTo "caller" needs a calling thread; pass a thread id instead.');
  if (ownerId === input.threadId) return yield* invalid("A thread cannot report to itself.");
  let current: ThreadId | undefined = ownerId;
  for (let depth = 0; current !== undefined; depth += 1) {
    if (depth >= MAX_CHAIN) return yield* invalid("The reportTo chain is too long.");
    const thread: OwnerShell | null | undefined = yield* input.threads
      .getThreadShell(current)
      .pipe(Effect.mapError(() => invalid("The reportTo thread could not be read.")));
    if (depth === 0 && (thread == null || thread.deletedAt !== null))
      return yield* invalid(`reportTo thread ${current} was not found in this environment.`);
    // A deleted thread further up ends the chain; it can no longer lead back here.
    if (thread == null || thread.deletedAt !== null) break;
    if (depth === 0 && thread.archivedAt !== null)
      return yield* invalid(`reportTo thread ${current} is archived.`);
    if (depth === 0) {
      yield* assertSameLink(input.caller, thread);
      yield* assertTargetWithinLimits(input.caller.limits, thread);
      if (!isReportToRecipient(thread)) {
        return yield* invalid("A delegated child cannot receive reportTo notices.");
      }
    }
    const next: ThreadId | undefined =
      thread.reportTo?.environmentId === undefined ? thread.reportTo?.threadId : undefined;
    if (next !== undefined && next === input.threadId)
      return yield* invalid(
        `reportTo would form a loop: thread ${ownerId} already reports, directly or through others, to this thread.`,
      );
    current = next;
  }
  return {
    threadId: ownerId,
    ...(input.reportOn === undefined || input.reportOn === "settle" ? {} : { on: input.reportOn }),
  } satisfies ThreadReportTo;
});

export const reportOnChoiceOf = (reportTo: ThreadReportTo): OrchestratorMcpReportOnChoice =>
  reportTo.on ?? "settle";
