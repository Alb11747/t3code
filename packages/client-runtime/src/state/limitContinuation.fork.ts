import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { RunId } from "@t3tools/contracts/baseSchemas";
import {
  canRunRefusedNow,
  type ClaudeKeepWarmActionInput,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import { msg, type M } from "gt-i18n";
import type { ServerProvider } from "@t3tools/contracts/server";

import { errorDisplayMessage } from "../errors/translatable.ts";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
  type AtomCommandResult,
} from "./runtime.ts";
import { resolveModelShortName } from "../providerClients.ts";
import type { EnvironmentThreadShell, ThreadOutline } from "./models.ts";
import { threadHandoffClosesComposer } from "./peerLinks.ts";
import {
  isProviderSnapshotPickerReady,
  resolveProviderInstanceDisplayName,
} from "./providerInstanceDisplay.ts";
import { canResumeThread } from "./threadExecution.ts";
import { threadSupportsProviderHandoff } from "./threadWorkflows.ts";

export interface LimitContinuationProvider {
  readonly instanceId: ProviderInstanceId;
  readonly driverKind: ProviderDriverKind;
  readonly displayName: string;
  /** Whether a model picker offers this provider's models. */
  readonly ready: boolean;
  readonly modelName: (slug: string) => string | undefined;
}

/**
 * Names where a run stopped by a usage limit would continue, once the composer's selection has
 * left the limited provider. Two instances of one provider can offer the same model, so there the
 * instance names the destination.
 */
export function resolveLimitContinuation(
  providers: ReadonlyArray<LimitContinuationProvider>,
  limitedInstanceId: ProviderInstanceId | undefined,
  selection: ModelSelection | null | undefined,
): string | null {
  if (
    limitedInstanceId === undefined ||
    selection == null ||
    selection.instanceId === limitedInstanceId
  )
    return null;
  const picked = providers.find((candidate) => candidate.instanceId === selection.instanceId);
  if (picked === undefined || !picked.ready) return null;
  const limited = providers.find((candidate) => candidate.instanceId === limitedInstanceId);
  if (limited?.driverKind === picked.driverKind) return picked.displayName;
  return picked.modelName(selection.model) ?? selection.model;
}

const continuationProvider = (provider: ServerProvider): LimitContinuationProvider => ({
  instanceId: provider.instanceId,
  driverKind: provider.driver,
  displayName: resolveProviderInstanceDisplayName(provider),
  ready:
    provider.enabled &&
    provider.availability !== "unavailable" &&
    isProviderSnapshotPickerReady(provider),
  modelName: (slug) => {
    const model = provider.models.find((candidate) => candidate.slug === slug);
    return model && (resolveModelShortName(model, provider.driver) ?? model.name);
  },
});

/**
 * The stopped run a mobile limit card can continue on `selection`, and the destination's name, or
 * null. It also offers a run whose own provider cannot resume, where the composer has no Resume.
 */
export function threadLimitContinuation(input: {
  readonly thread: Pick<EnvironmentThreadShell, "runtime" | "latestRun" | "handoff">;
  readonly projection: ThreadOutline;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly selection: ModelSelection | null | undefined;
}): { readonly runId: RunId; readonly name: string } | null {
  const { thread, projection, selection } = input;
  const runId = thread.latestRun?.runId;
  if (
    runId === undefined ||
    selection == null ||
    thread.runtime?.status !== "failed" ||
    thread.runtime.lastErrorClass !== "usage_limit" ||
    !canResumeThread(projection, runId, false) ||
    !threadSupportsProviderHandoff(projection) ||
    threadHandoffClosesComposer(thread.handoff)
  )
    return null;
  const name = resolveLimitContinuation(
    input.providers.map(continuationProvider),
    projection.runs.find((run) => run.id === runId)?.providerInstanceId,
    selection,
  );
  return name === null ? null : { runId, name };
}

/** A retry, quota check or snooze can outlive the router's actual reset. */
export function refusedTurnRelease(
  thread: Pick<
    EnvironmentThreadShell,
    "id" | "runtime" | "latestRun" | "archivedAt" | "source" | "snoozedUntil"
  >,
  noticeResetAt: string | null,
  permitted: boolean,
) {
  const { runtime, latestRun, source } = thread;
  const request = source.pendingRuntimeRequest;
  if (
    (request != null && request.blocking !== false) ||
    !permitted ||
    thread.archivedAt !== null ||
    !latestRun ||
    runtime?.status !== "failed" ||
    runtime.lastErrorClass !== "usage_limit" ||
    !canRunRefusedNow(runtime.lastErrorCode, runtime.lastError) ||
    noticeResetAt === null ||
    noticeResetAt !== runtime.usageLimitResetAt
  )
    return null;
  const recovery = source.limitRecovery;
  // A release can already be resuming this run when a card is opened on another device.
  const reset = Date.parse(noticeResetAt);
  // An account change makes the retry due immediately, but a user snooze still blocks it.
  const snooze = thread.snoozedUntil ? Date.parse(thread.snoozedUntil) : 0;
  const resetMs =
    recovery?.autoResume &&
    recovery.runId === latestRun.runId &&
    recovery.resetAt === noticeResetAt &&
    recovery.nextCheckAt
      ? Math.min(reset, Math.max(snooze, Date.parse(recovery.nextCheckAt)))
      : reset;
  if (!Number.isFinite(resetMs)) return null;
  return { runId: latestRun.runId, threadId: thread.id, resetMs };
}

/**
 * One per native limit card. Ignore duplicate taps, including before the pending state renders
 * and after success while the shell catches up. The server continues the run as part of release.
 */
export function makeRunRefusedNow() {
  let sent: RunId | null = null;
  return async (options: {
    readonly target: NonNullable<ReturnType<typeof refusedTurnRelease>>;
    readonly nowMs: number;
    readonly requestId: () => string;
    readonly release: (
      input: ClaudeKeepWarmActionInput,
    ) => Promise<AtomCommandResult<unknown, unknown>>;
    readonly setRun: (run: RunId | null) => void;
    readonly setError: (message: string | null) => void;
    readonly resolve: M;
  }) => {
    const { runId, threadId, resetMs } = options.target;
    if (sent === runId || !(options.nowMs < resetMs)) return;
    sent = runId;
    options.setRun(runId);
    options.setError(null);
    const result = await options.release({
      threadId,
      action: "release",
      untilReset: true,
      requestId: options.requestId(),
    });
    if (result._tag === "Success" || sent !== runId) return;
    sent = null;
    options.setRun(null);
    if (!isAtomCommandInterrupted(result)) {
      options.setError(
        errorDisplayMessage(squashAtomCommandFailure(result), options.resolve) ??
          options.resolve(msg("Could not resume thread")),
      );
    }
  };
}
