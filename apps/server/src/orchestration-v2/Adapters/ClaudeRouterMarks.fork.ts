import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";

import { customClaudeApiEndpointHost } from "../../provider/Drivers/ClaudeSkills.ts";
import type * as ServerSettings from "../../serverSettings.ts";
import { isConfiguredRouterHub } from "../../usage/ConfiguredRouterHub.fork.ts";
import type { ClaudeAgentSdkQueryOptions } from "./ClaudeAdapter.ts";

// T3 owns the work marks and handles wait-when-out through control/pin.
export const T3_ROUTER_HEADER =
  /^\s*x-t3-(?:router-(?:delegate|worker|coordinator|thread)|wait-when-out):/im;

export interface ClaudeRouterMarks {
  readonly routerDelegate: boolean;
  readonly routerWorker: boolean;
  readonly routerCoordinator: boolean;
}

export const claudeRouterMarksKey = (marks: ClaudeRouterMarks) =>
  (marks.routerDelegate ? ":router-delegate" : "") +
  (marks.routerWorker ? ":router-worker" : "") +
  (marks.routerCoordinator ? ":router-coordinator" : "");

const withoutT3RouterHeaders = (headers: string) =>
  headers
    .split(/\r?\n/)
    .filter((line) => !T3_ROUTER_HEADER.test(line))
    .join("\n");

/** Drops router marks inherited from the environment or inline settings; T3 adds its own. */
export const withoutInheritedRouterHeaders = (
  queryOptions: ClaudeAgentSdkQueryOptions,
): ClaudeAgentSdkQueryOptions => {
  let options = queryOptions;
  const inheritedHeaders = options.env?.ANTHROPIC_CUSTOM_HEADERS;
  if (inheritedHeaders !== undefined && T3_ROUTER_HEADER.test(inheritedHeaders))
    options = {
      ...options,
      env: {
        ...options.env,
        ANTHROPIC_CUSTOM_HEADERS: withoutT3RouterHeaders(inheritedHeaders),
      },
    };
  const inlineSettings = options.settings;
  if (typeof inlineSettings === "object") {
    const headers = inlineSettings.env?.ANTHROPIC_CUSTOM_HEADERS;
    if (typeof headers === "string" && T3_ROUTER_HEADER.test(headers))
      options = {
        ...options,
        settings: {
          ...inlineSettings,
          env: {
            ...inlineSettings.env,
            ANTHROPIC_CUSTOM_HEADERS: withoutT3RouterHeaders(headers),
          },
        },
      };
  }
  return options;
};

export const makeClaudeRouterWorkMarks = <E>(input: {
  readonly configuredBaseUrl: (cwd: string | null) => Effect.Effect<string | undefined, E>;
  readonly serverSettings: Option.Option<ServerSettings.ServerSettingsService["Service"]>;
}) => {
  const { configuredBaseUrl, serverSettings } = input;
  // The router work marks this turn's process would send. Only a configured hub gets them,
  // so a mark without one must not change the query key and replace a live process for nothing.
  const effectiveRouterWorkMarks = Effect.fnUntraced(function* (
    policy: Pick<
      ProviderAdapter.ProviderAdapterRuntimePolicy,
      "cwd" | "routerDelegate" | "routerWorker" | "routerCoordinator"
    >,
  ) {
    const none: ClaudeRouterMarks = {
      routerDelegate: false,
      routerWorker: false,
      routerCoordinator: false,
    };
    if (!policy.routerDelegate && !policy.routerWorker && !policy.routerCoordinator) return none;
    if (Option.isNone(serverSettings)) return none;
    // An unreadable settings file must not fail a turn that could reuse its live process.
    const baseUrl = yield* configuredBaseUrl(policy.cwd).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not read Claude settings for router work marks.", {
          cwd: policy.cwd,
          cause,
        }).pipe(Effect.as(undefined)),
      ),
    );
    if (baseUrl === undefined || customClaudeApiEndpointHost(baseUrl) === undefined) return none;
    const hub = yield* serverSettings.value.getSettings.pipe(
      Effect.map(({ usageLimitSources }) => isConfiguredRouterHub(baseUrl, usageLimitSources)),
      Effect.orElseSucceed(() => false),
    );
    return hub
      ? {
          routerDelegate: policy.routerDelegate === true,
          routerWorker: policy.routerWorker === true,
          routerCoordinator: policy.routerCoordinator === true,
        }
      : none;
  });

  const routerCoordinatorPending = Effect.fnUntraced(
    function* (
      live: {
        readonly stopping: boolean;
        readonly nativeThreadId: string;
        readonly settingsCwd: string | null;
        readonly routerMarks: ClaudeRouterMarks;
      } | null,
      providerThread: OrchestrationV2ProviderThread,
      coordinator: boolean,
    ) {
      if (
        live === null ||
        live.stopping ||
        live.nativeThreadId !== providerThread.nativeThreadRef?.nativeId
      )
        return false;
      // Off a hub the mark is never sent, so nothing waits for a restart.
      const wanted = yield* effectiveRouterWorkMarks({
        cwd: live.settingsCwd,
        routerCoordinator: coordinator,
      });
      return wanted.routerCoordinator !== live.routerMarks.routerCoordinator;
    },
    Effect.orElseSucceed(() => false),
  );

  return { effectiveRouterWorkMarks, routerCoordinatorPending };
};
