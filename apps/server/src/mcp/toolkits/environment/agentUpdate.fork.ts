import { AuthSessionId, type EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { DesktopUpdateState } from "@t3tools/contracts/ipc";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  DEFAULT_PREPARE_RESTART_BUDGET_MS,
  DEFAULT_PREPARE_RESTART_DOWNTIME_MS,
} from "@t3tools/contracts/prepareRestart.fork";
import { ServerSelfUpdateError } from "@t3tools/contracts/server";
import { cliReleaseChannelOf } from "@t3tools/shared/cliRelease";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as HttpClient from "effect/http/HttpClient";

import packageJson from "../../../../package.json" with { type: "json" };
import { SessionStore } from "../../../auth/SessionStore.ts";
import { resolveMirrorVersion, resolveNewestVersion } from "../../../cli/update.ts";
import { forkLineageRefusal } from "../../../cloud/selfUpdate.fork.ts";
import { ServerSelfUpdate } from "../../../cloud/selfUpdate.ts";
import { ServiceLauncherClient } from "../../../cloud/serviceLauncherClient.ts";
import { compareExactServiceVersions } from "../../../cloud/serviceProtocol.ts";
import { ServerConfig } from "../../../config.ts";
import { IdleCompactionService } from "../../../orchestration-v2/IdleCompactionService.ts";
import { ManagedPolicy } from "../../../policy/ManagedPolicy.ts";
import { managedUpdateMirror, managedUpdateRefusal } from "../../../policy/managedUpdates.ts";
import { DesktopTelemetryReceiver } from "../../../resourceTelemetry/DesktopTelemetryReceiver.ts";
import { McpInvocationContext } from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";

import { AgentUpdate, refused, type UpdateTool } from "./updateTool.fork.ts";

const isMcpFailure = Schema.is(OrchestratorMcpFailure);

const local = Effect.fn("AgentUpdate.local")(function* (target: EnvironmentId | undefined) {
  const scope = yield* McpInvocationContext;
  if (scope.client?.linked || (target !== undefined && target !== scope.environmentId)) {
    return yield* refused("T3 Code updates are local. Ask a thread on that machine.");
  }
  return yield* AgentUpdate;
});

type Input = typeof UpdateTool.parametersSchema.Type;
export const handler = McpToolAccess.either(
  (input: Input) => input.action === "check",
  McpToolAccess.reads(({ environmentId }: Input) =>
    Effect.flatMap(local(environmentId), (service) => service.check),
  ),
  McpToolAccess.writesEnvironment(({ environmentId }: Input, recheck) =>
    Effect.gen(function* () {
      const service = yield* local(environmentId);
      // Environment writes reload thread modes, but an outside client's ceiling is request-scoped.
      const authorize = recheck.pipe(
        Effect.flatMap(({ scope }) =>
          scope.client === undefined
            ? Effect.void
            : service.verifyActive(AuthSessionId.make(scope.client.sessionId)).pipe(
                Effect.tapError((error) =>
                  Effect.logDebug("Update session check failed", { reason: error._tag }),
                ),
                Effect.mapError(
                  () =>
                    new OrchestratorMcpFailure({
                      code: "capability_denied",
                      message: "Cannot confirm an active MCP session.",
                    }),
                ),
              ),
        ),
      );
      yield* authorize;
      return yield* service.install(authorize);
    }),
  ),
);

export function desktopStatus(
  installedVersion: string,
  state?: Pick<
    DesktopUpdateState,
    | "enabled"
    | "status"
    | "currentVersion"
    | "downloadedVersion"
    | "availableVersion"
    | "checkedAt"
    | "message"
  >,
) {
  if (!state)
    return { installedVersion, availableVersion: null, status: "No desktop update report yet." };
  return {
    installedVersion: state.currentVersion,
    availableVersion: state.downloadedVersion ?? state.availableVersion,
    checkedAt: state.checkedAt,
    status:
      !state.enabled || state.status === "error" || state.status === "disabled"
        ? (state.message ?? "Desktop updates are unavailable.")
        : state.status,
  };
}

export const make = Effect.fn("AgentUpdate.make")(function* (options: {
  readonly installedVersion: string;
  readonly desktop: boolean;
  readonly blocked: string | undefined;
  readonly check: AgentUpdate["Service"]["check"];
  readonly prepare: IdleCompactionService["Service"]["prepareRestart"];
  readonly updater: ServerSelfUpdate["Service"];
}) {
  const gate = yield* Semaphore.make(1);
  const { installedVersion, desktop, blocked, updater } = options;
  const check =
    blocked === undefined
      ? options.check.pipe(
          Effect.map((report) => {
            if (report.availableVersion === null) return report;
            const reason = forkLineageRefusal(installedVersion, report.availableVersion);
            return reason ? { ...report, availableVersion: null, status: reason } : report;
          }),
        )
      : Effect.succeed({
          installedVersion,
          availableVersion: null,
          status: blocked,
        });
  const install = Effect.fn("AgentUpdate.prepareAndInstall")(function* <R>(
    recheck: Effect.Effect<unknown, OrchestratorMcpFailure, R>,
  ) {
    if (blocked !== undefined) return yield* refused(blocked);
    // Without a channel the desktop checks its own feed. Its last report may be stale.
    const available = desktop ? undefined : yield* options.check;
    if (available?.availableVersion === null) return available;
    const targetVersion = available?.availableVersion ?? installedVersion;
    const refusal = forkLineageRefusal(installedVersion, targetVersion);
    if (refusal) return yield* refused(refusal);
    yield* recheck;
    const budgetMs = DEFAULT_PREPARE_RESTART_BUDGET_MS;
    yield* options.prepare({ downtimeMs: DEFAULT_PREPARE_RESTART_DOWNTIME_MS, budgetMs }).pipe(
      Effect.timeout(budgetMs),
      Effect.flatMap((result) =>
        result.timedOut || result.sent.some(({ status }) => status !== "completed")
          ? Effect.logWarning("Restart preparation incomplete. Continuing update.")
          : Effect.void,
      ),
      Effect.catchCause((cause) =>
        Effect.logWarning("Restart preparation failed. Continuing update.", { cause }),
      ),
    );
    yield* recheck;
    // The service reports installing after staging, immediately before launcher handoff.
    // Desktop has a separate commit boundary below.
    const authorizeHandoff = recheck.pipe(
      Effect.provide(yield* Effect.context<R>()),
      Effect.asVoid,
      Effect.mapError((cause) => new ServerSelfUpdateError({ reason: cause.message, cause })),
    );
    const result = yield* updater
      .update(
        { targetVersion },
        desktop ? undefined : (stage) => (stage === "installing" ? authorizeHandoff : Effect.void),
      )
      .pipe(
        Effect.mapError((error) =>
          isMcpFailure(error.cause) ? error.cause : refused(error.reason),
        ),
      );
    if (result.method === "desktop-app") {
      const reason = forkLineageRefusal(installedVersion, result.targetVersion);
      if (reason) return yield* refused(reason);
      if (result.desktopUpdateToken === undefined)
        return yield* refused("No desktop install was prepared.");
      yield* recheck;
      return yield* updater
        .commitDesktopUpdate(result.desktopUpdateToken)
        .pipe(Effect.mapError((error) => refused(error.reason)));
    }
    return {
      installedVersion,
      availableVersion: result.targetVersion,
      status: "Launcher accepted. Update pending. Stop now. Verify the version after recovery.",
    };
  });
  return {
    check,
    install: Effect.fn("AgentUpdate.install")(function* <R>(
      recheck: Effect.Effect<unknown, OrchestratorMcpFailure, R>,
    ) {
      const result = yield* gate.withPermitsIfAvailable(1)(install(recheck));
      if (Option.isNone(result)) return yield* refused("A T3 Code update is already in progress.");
      return result.value;
    }),
  };
});

export const layer = Layer.effect(
  AgentUpdate,
  Effect.gen(function* () {
    const config = yield* ServerConfig;
    const launcher = yield* ServiceLauncherClient;
    const policy = yield* ManagedPolicy;
    const receiver = yield* DesktopTelemetryReceiver;
    const client = yield* HttpClient.HttpClient;
    const installedVersion = packageJson.version;
    const desktop = config.mode === "desktop";
    const channel = cliReleaseChannelOf(installedVersion);
    const mirror = managedUpdateMirror(policy.document);
    const supported = desktop
      ? config.desktopTelemetryControlFd !== undefined
      : launcher.managed && launcher.protocol !== undefined;
    const blocked = supported
      ? managedUpdateRefusal(policy.document, desktop ? undefined : channel)
      : "This server cannot update itself. Use the desktop app or background service.";
    const service = yield* make({
      installedVersion,
      desktop,
      blocked,
      updater: yield* ServerSelfUpdate,
      prepare: (yield* IdleCompactionService).prepareRestart,
      check: desktop
        ? Effect.scoped(
            receiver.desktopUpdates.pipe(
              Effect.map(({ latest }) =>
                desktopStatus(installedVersion, Option.getOrUndefined(latest)?.state),
              ),
            ),
          )
        : (mirror === undefined
            ? resolveNewestVersion(channel)
            : resolveMirrorVersion(mirror, channel)
          ).pipe(
            Effect.provideService(HttpClient.HttpClient, client),
            Effect.mapError((error) => refused(error.reason)),
            Effect.map((latest) => {
              const newer = compareExactServiceVersions(latest, installedVersion) > 0;
              return {
                installedVersion,
                availableVersion: newer ? latest : null,
                status: newer ? "available" : "up-to-date",
              };
            }),
          ),
    });
    return AgentUpdate.of({ ...service, verifyActive: (yield* SessionStore).verifyActive });
  }),
);

export const layerTest = Layer.succeed(AgentUpdate, {
  verifyActive: Effect.fn("AgentUpdate.verifyActive")(() => Effect.die("Unexpected session check")),
  check: Effect.die("Unexpected T3 update check"),
  install: Effect.fn("AgentUpdate.install")(() => Effect.die("Unexpected T3 install")),
});
