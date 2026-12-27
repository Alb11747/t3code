import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  OrchestratorMcpFailure,
  OrchestratorMcpThreadInterruptInput,
  OrchestratorMcpThreadInterruptResult,
  OrchestratorMcpThreadReadInput,
  OrchestratorMcpThreadReadResult,
  OrchestratorMcpThreadWaitInput,
  OrchestratorMcpThreadWaitResult,
  type OrchestratorMcpEnvironmentLinksResult,
  type OrchestratorMcpReportingThread,
  OrchestratorMcpCapabilitiesInput,
  OrchestratorMcpCapabilitiesResult,
} from "@t3tools/contracts/orchestratorMcp";
import type { PeerLinkError } from "@t3tools/contracts/peerLink";
import { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import * as Context from "effect/Context";
import * as Clock from "effect/Clock";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as Tool from "effect/ai/Tool";

import { runtimeModeRank } from "../mcp/delegatedTaskModes.ts";
import { forwardedLaunchOwner } from "../mcp/reportTo.fork.ts";
import { assertNotLinked } from "../mcp/linkOrigin.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import {
  DEFAULT_WAIT_TIMEOUT_MS,
  MAX_WAIT_TIMEOUT_MS,
  readCaller,
  unavailable,
  validateThreadWaitTimeoutMs,
} from "../mcp/threadAccess.ts";
import { downgradePriorityMark } from "../mcp/priorityArgument.fork.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as PeerMcpClient from "./PeerMcpClient.ts";
import { PeerReportersTool } from "./reportToProtocol.fork.ts";

type Scope = McpInvocationContext.McpInvocationScope;

/** How long a linked machine that did not answer is left out of the reporting-thread lookup. */
const REPORTERS_RETRY_MS = 5 * 60_000;

/**
 * Runs T3 MCP tools in a linked environment for an agent here. The tool's own
 * declaration checks the agent here first; the linked environment then holds
 * the call to the link's access, narrowed to the agent's modes, which every
 * forwarded call carries.
 */
export class PeerForwarding extends Context.Service<
  PeerForwarding,
  {
    /**
     * Runs `tool` in the linked environment `environmentId` with `params`. A
     * `t3_thread_wait` goes in pieces short enough to survive any route.
     */
    readonly call: <T extends Tool.Any>(
      scope: Scope,
      tool: T,
      environmentId: EnvironmentId,
      params: Tool.Parameters<T>,
    ) => Effect.Effect<Tool.Success<T>, OrchestratorMcpFailure>;
    /** `t3_thread_read` there. */
    readonly readThread: (
      scope: Scope,
      environmentId: EnvironmentId,
      input: OrchestratorMcpThreadReadInput,
    ) => Effect.Effect<OrchestratorMcpThreadReadResult, OrchestratorMcpFailure>;
    /** `t3_thread_interrupt` there. */
    readonly interruptThread: (
      scope: Scope,
      environmentId: EnvironmentId,
      input: OrchestratorMcpThreadInterruptInput,
      exactRun?: true,
    ) => Effect.Effect<OrchestratorMcpThreadInterruptResult, OrchestratorMcpFailure>;
    /** `t3_thread_wait` there, bounded like a local wait. */
    readonly waitForThread: (
      scope: Scope,
      environmentId: EnvironmentId,
      input: OrchestratorMcpThreadWaitInput,
      questionCursor?: string,
    ) => Effect.Effect<OrchestratorMcpThreadWaitResult, OrchestratorMcpFailure>;
    /** Fork: refuses a launch with `account` there when that environment would ignore it. */
    readonly requireLaunchAccount: (
      scope: Scope,
      environmentId: EnvironmentId,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly requirePlanUsageOnly: (
      scope: Scope,
      environmentId: EnvironmentId,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly requireCodexFunding: (
      scope: Scope,
      environmentId: EnvironmentId,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly requireCompactionLimits: (
      scope: Scope,
      environmentId: EnvironmentId,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly reportingThreads: (
      scope: Scope,
      ownerThreadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<(typeof OrchestratorMcpReportingThread)["Type"]>>;
    /** The environments this one links to, as an agent sees them. */
    readonly links: (
      scope: Scope,
    ) => Effect.Effect<OrchestratorMcpEnvironmentLinksResult, OrchestratorMcpFailure>;
  }
>()("t3/peer/PeerForwarding") {}

/** What an agent hears when it names another machine while a managed policy turns links off. */
export const linkedEnvironmentsOff = new OrchestratorMcpFailure({
  code: "capability_denied",
  message:
    "Linked environments is turned off on this machine by its organization's policy, so no tool can act on another machine. Leave out environmentId to work here.",
});

const isRuntimeMode = Schema.is(RuntimeMode);

const linkStorageFailure = (error: PeerLinkError) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });

/** The linked environment a call names, or nothing when it names this one. */
export const remoteTarget = (scope: Scope, environmentId: EnvironmentId | undefined) =>
  environmentId === scope.environmentId ? undefined : environmentId;

// Older peers reject beforePosition during parameter validation.
const BEFORE_POSITION_REFUSAL =
  /^Invalid parameters for tool 't3_thread_read': (?:Unknown arguments? (?:"[^"]+", )*"beforePosition"(?:, "[^"]+")*\. Accepted arguments: |Expected no excess property\s+at \["beforePosition"\])/;
export const refusesBeforePosition = (failure: {
  readonly code: string;
  readonly message: string;
}) => failure.code === "invalid_request" && BEFORE_POSITION_REFUSAL.test(failure.message);

/** A newest-page read, retried as the peer always served it when the peer refuses the cursor. */
const readNewestOrRetry = Effect.fn("PeerForwarding.readNewestOrRetry")(function* <A>(
  read: (args: unknown) => Effect.Effect<A, OrchestratorMcpFailure>,
  newest: unknown,
  params: unknown,
) {
  return yield* read(newest).pipe(Effect.catchIf(refusesBeforePosition, () => read(params)));
});

const make = Effect.gen(function* () {
  const peers = yield* PeerMcpClient.PeerMcpClient;
  const links = yield* PeerLinks.PeerLinks;
  const crypto = yield* Digest.Digest;
  const random = yield* SecureRandom.SecureRandom;
  const threads = yield* ThreadManagement.ThreadManagementService;

  /**
   * The caller's own limits and thread, which travel with every forwarded call: the peer sees only the
   * link's credential, so a caller that may not control threads here is refused here. Work a
   * link started never uses this environment's links, since the peer would see this
   * environment's session instead of that link, and its fence could not hold.
   */
  const forwardingCaller = (scope: Scope) =>
    readCaller().pipe(
      Effect.tap((caller) => assertNotLinked(caller, "use this environment's links")),
      Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
      Effect.provideService(ThreadManagement.ThreadManagementService, threads),
    );

  /**
   * Every caller here reaches the peer as the one link session, so a retry
   * key is scoped to its caller before it leaves: two agents here reusing a
   * key never collide there, and one agent retrying gets its first result.
   */
  const scopedRequestId = (namespace: string, clientRequestId: string) =>
    crypto.digest(Digest.sha256, new TextEncoder().encode(`${namespace}\n${clientRequestId}`)).pipe(
      Effect.map((digest) => `fwd:${Hex.encode(digest)}`),
      Effect.orDie,
    );

  /**
   * The linked environment refuses a mode above the link's access too, but as
   * "broader than parent mode", which misleads when the parent here is broader.
   * A read-only link refuses the launch there with its own capability error,
   * and an expired one is left to say it expired.
   */
  const assertWithinLinkAccess = Effect.fn("PeerForwarding.assertWithinLinkAccess")(function* (
    environmentId: EnvironmentId,
    requested: unknown,
  ) {
    if (!isRuntimeMode(requested)) return;
    const link = yield* links.get(environmentId).pipe(Effect.mapError(linkStorageFailure));
    if (Option.isNone(link)) return;
    if (DateTime.isLessThanOrEqualTo(link.value.expiresAt, yield* DateTime.now)) return;
    const { label, access } = link.value;
    if (access === "read-only" || runtimeModeRank(requested) <= runtimeModeRank(access)) return;
    return yield* new OrchestratorMcpFailure({
      code: "runtime_mode_escalation_denied",
      message: `Linked environment "${label}" was linked with ${access} access, so work there cannot run in ${requested}. Omit runtimeMode to run it at a mode up to ${access}, or link it again with broader access.`,
    });
  });

  /** Tool and contract schemas are plain data: they encode and decode without services. */
  const forward = Effect.fn("PeerForwarding.forward")(function* <A>(
    scope: Scope,
    toolName: string,
    parameters: Schema.Top,
    success: Schema.Top,
    environmentId: EnvironmentId,
    params: unknown,
    questionCursor?: string,
  ) {
    const { caller, limits } = yield* forwardingCaller(scope);
    const encoded = (yield* Schema.encodeUnknownEffect(parameters as Schema.Encoder<unknown>)(
      params,
    ).pipe(Effect.mapError(unavailable))) as Record<string, unknown>;
    const { environmentId: _target, ...args } = encoded;
    yield* assertWithinLinkAccess(environmentId, args.runtimeMode);
    if (toolName === "t3_thread_launch" && typeof args.reportTo === "string") {
      args.reportTo = yield* forwardedLaunchOwner(args.reportTo, scope.environmentId, caller?.id);
    }
    // A pending upload lives here, so it cannot go with the call.
    if (Array.isArray(args.attachments) && args.attachments.length > 0) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "A launch in a linked environment cannot carry attachments yet.",
      });
    }
    // A call whose answer the link lost may have run there. A send always forwards a retry key,
    // which the linked environment replays, so the caller can retry it at most once.
    const replaysByKey = toolName === "t3_thread_send";
    const requestId =
      typeof args.clientRequestId === "string"
        ? args.clientRequestId
        : replaysByKey
          ? yield* random.uuidV4()
          : undefined;
    if (requestId !== undefined) {
      // A resumed thread gets a new session namespace after a server restart.
      const namespace =
        replaysByKey && scope.thread !== undefined
          ? `thread:${scope.thread.threadId}`
          : scope.requestNamespace;
      args.clientRequestId = yield* scopedRequestId(namespace, requestId);
    }
    // So a message sent there names the thread that sent it, even to a client that cannot reach here.
    const sender =
      caller === undefined
        ? undefined
        : {
            environmentId: scope.environmentId,
            threadId: caller.id,
            title: caller.title,
          };
    return yield* peers
      .call({
        environmentId,
        tool: toolName,
        questionCursor,
        arguments: downgradePriorityMark(toolName, args),
        limits,
        ...(sender === undefined ? {} : { sender }),
        success: success as Schema.Decoder<A>,
      })
      .pipe(
        Effect.mapError((error) => {
          const detail = PeerMcpClient.unconfirmedReplyDetail(error);
          return detail === undefined || !replaysByKey || requestId === undefined
            ? error
            : new OrchestratorMcpFailure({
                code: error.code,
                message: `${detail} The message may have been sent there. Retrying with clientRequestId "${requestId}" is safe: it is sent at most once.`,
              });
        }),
      );
  });

  const readThread: PeerForwarding["Service"]["readThread"] = (scope, environmentId, input) =>
    forward<OrchestratorMcpThreadReadResult>(
      scope,
      "t3_thread_read",
      OrchestratorMcpThreadReadInput,
      OrchestratorMcpThreadReadResult,
      environmentId,
      input,
    );

  const interruptThread: PeerForwarding["Service"]["interruptThread"] = (
    scope,
    environmentId,
    input,
    exactRun,
  ) =>
    forward<OrchestratorMcpThreadInterruptResult>(
      scope,
      // A distinct method fails closed even if the peer downgraded after discovery.
      exactRun ? "t3_peer_interrupt_run" : "t3_thread_interrupt",
      OrchestratorMcpThreadInterruptInput,
      OrchestratorMcpThreadInterruptResult,
      environmentId,
      input,
    );

  const waitForThread: PeerForwarding["Service"]["waitForThread"] = (
    scope,
    environmentId,
    input,
    questionCursor,
  ) =>
    forward<OrchestratorMcpThreadWaitResult>(
      scope,
      "t3_thread_wait",
      OrchestratorMcpThreadWaitInput,
      OrchestratorMcpThreadWaitResult,
      environmentId,
      {
        ...input,
        timeoutMs: Math.min(
          MAX_WAIT_TIMEOUT_MS,
          Math.max(1, input.timeoutMs ?? DEFAULT_WAIT_TIMEOUT_MS),
        ),
      },
      questionCursor,
    );

  // While a policy turns links off, agents start nothing over them. Tasks already running there
  // keep following through readThread, waitForThread and interruptThread, so they still finish.
  const requireEnabled =
    links.disabled === undefined ? Effect.void : Effect.fail(linkedEnvironmentsOff);

  // Older peers page some cursorless reads forward; ask for the newest page, as a read here gets.
  const newestPage = (toolName: string, params: unknown) => {
    if (toolName !== "t3_thread_read") return undefined;
    const input = params as OrchestratorMcpThreadReadInput;
    return input.afterPosition === undefined && input.beforePosition === undefined
      ? { ...input, beforePosition: Number.MAX_SAFE_INTEGER }
      : undefined;
  };

  const call: PeerForwarding["Service"]["call"] = (scope, tool, environmentId, params) => {
    const forwardTool = (
      args: unknown,
    ): Effect.Effect<Tool.Success<typeof tool>, OrchestratorMcpFailure> =>
      forward(scope, tool.name, tool.parametersSchema, tool.successSchema, environmentId, args);
    const newest = newestPage(tool.name, params);
    const forwarded: Effect.Effect<
      Tool.Success<typeof tool>,
      OrchestratorMcpFailure
    > = tool.name === "t3_thread_wait"
      ? (validateThreadWaitTimeoutMs((params as OrchestratorMcpThreadWaitInput).timeoutMs).pipe(
          Effect.flatMap((timeoutMs) =>
            waitForThread(scope, environmentId, {
              ...(params as OrchestratorMcpThreadWaitInput),
              timeoutMs,
            }),
          ),
        ) as Effect.Effect<Tool.Success<typeof tool>, OrchestratorMcpFailure>)
      : newest === undefined
        ? forwardTool(params)
        : readNewestOrRetry(forwardTool, newest, params);
    return Effect.andThen(requireEnabled, forwarded);
  };

  /**
   * The next step for an agent whose machine is not linked: without it, an
   * empty list reads as a dead end and agents go looking elsewhere.
   */
  const NOT_LISTED =
    "Not listed: not linked yet. Call t3_environment_link with a hint from the user's words.";

  const listLinks: PeerForwarding["Service"]["links"] = Effect.fn("PeerForwarding.listLinks")(
    function* (scope) {
      yield* forwardingCaller(scope);
      yield* requireEnabled;
      const listed = yield* links.list.pipe(Effect.mapError(linkStorageFailure));
      return {
        environmentId: scope.environmentId,
        links: listed.map((link) => ({
          environmentId: link.environmentId,
          label: link.label,
          status: link.status,
          access: link.access,
          expiresAt: DateTime.formatIso(link.expiresAt),
          lastError: link.lastError,
        })),
        notListed: NOT_LISTED,
      };
    },
  );

  // Older environments drop unknown options. Verify required behavior before forwarding.
  const requireFeature = (
    scope: Scope,
    environmentId: EnvironmentId,
    feature: "launchAccount" | "planUsageOnly" | "codexFunding" | "compactionLimits",
    option: string,
  ) =>
    requireEnabled.pipe(
      Effect.andThen(
        forward<OrchestratorMcpCapabilitiesResult>(
          scope,
          "orchestrator_capabilities",
          OrchestratorMcpCapabilitiesInput,
          OrchestratorMcpCapabilitiesResult,
          environmentId,
          {},
        ),
      ),
      Effect.flatMap((capabilities) =>
        capabilities.features[feature] === true
          ? Effect.void
          : Effect.fail(
              new OrchestratorMcpFailure({
                code: "invalid_request",
                message:
                  feature === "launchAccount"
                    ? "That linked environment runs an older T3 Code that would ignore `account`. Nothing was created. Update it, or launch without `account`."
                    : `That linked environment would ignore ${option}. Update its T3 Code before using this setting.`,
              }),
            ),
      ),
    );

  // Every thread read asks every linked machine, so one that is off would cost each read 2 seconds.
  const reportersSilentUntil = new Map<EnvironmentId, number>();

  return PeerForwarding.of({
    call,
    requireLaunchAccount: Effect.fn("PeerForwarding.requireLaunchAccount")(
      (scope: Scope, environmentId: EnvironmentId) =>
        requireFeature(scope, environmentId, "launchAccount", "account"),
    ),
    requirePlanUsageOnly: Effect.fn("PeerForwarding.requirePlanUsageOnly")(
      (scope: Scope, environmentId: EnvironmentId) =>
        requireFeature(scope, environmentId, "planUsageOnly", "planUsageOnly"),
    ),
    requireCodexFunding: Effect.fn("PeerForwarding.requireCodexFunding")(
      (scope: Scope, environmentId: EnvironmentId) =>
        requireFeature(scope, environmentId, "codexFunding", "codexFunding and codexQuotaWait"),
    ),
    requireCompactionLimits: Effect.fn("PeerForwarding.requireCompactionLimits")(
      (scope: Scope, environmentId: EnvironmentId) =>
        requireFeature(scope, environmentId, "compactionLimits", "compactionLimits"),
    ),
    reportingThreads: Effect.fn("PeerForwarding.reportingThreads")(
      function* (scope, ownerThreadId) {
        const { limits } = yield* forwardingCaller(scope);
        const now = yield* Clock.currentTimeMillis;
        const names = (yield* links.names).filter(
          ({ environmentId }) => (reportersSilentUntil.get(environmentId) ?? 0) <= now,
        );
        const reports = yield* Effect.forEach(
          names,
          ({ environmentId }) =>
            peers
              .call({
                environmentId,
                tool: PeerReportersTool.name,
                arguments: { ownerThreadId, ownerEnvironmentId: scope.environmentId },
                limits,
                success: PeerReportersTool.successSchema,
              })
              .pipe(
                Effect.map(({ reporters }) =>
                  reporters.map((reporter) => ({
                    ...reporter,
                    environmentId,
                    link: McpInvocationContext.threadLinkFor(
                      { ...scope, environmentId },
                      reporter.threadId,
                      reporter.title,
                    ),
                  })),
                ),
                Effect.timeoutOrElse({
                  duration: "2 seconds",
                  orElse: () =>
                    Effect.sync(() => {
                      reportersSilentUntil.set(environmentId, now + REPORTERS_RETRY_MS);
                      return [];
                    }),
                }),
                Effect.orElseSucceed(() => []),
              ),
          { concurrency: 4 },
        );
        return reports.flat().slice(0, 20);
      },
      Effect.orElseSucceed(() => []),
    ),
    readThread,
    interruptThread,
    waitForThread,
    links: listLinks,
  });
});

export const layer = Layer.effect(PeerForwarding, make);
