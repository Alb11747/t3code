import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as CodexClient from "effect-codex-app-server/client";
import * as CodexSchema from "effect-codex-app-server/schema";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import { codexRouteBaseUrl } from "../../provider/CodexProvider.ts";
import { codexRouterHeaderKey } from "../../provider/CodexRouterHeaders.fork.ts";
import type { ServerSettingsService } from "../../serverSettings.ts";
import { isConfiguredRouterHub } from "../../usage/ConfiguredRouterHub.fork.ts";

// Admission's own launch read failed; the start fails here only where a failed read did before.
export class CodexAdmissionConfigUnavailableError extends Schema.TaggedError<CodexAdmissionConfigUnavailableError>()(
  "CodexAdmissionConfigUnavailableError",
  { cause: Schema.optional(Schema.Defect()) },
) {
  override get message() {
    return "Could not read the Codex workspace config.";
  }
}

const decodeAdmittedConfig = Schema.decodeUnknownEffect(CodexSchema.V2ConfigReadResponse__Config);

/** Funding and T3's router work marks share one header key per loaded thread. */
export const makeCodexWorkspaceFunding = (input: {
  readonly client: CodexClient.CodexAppServerClient["Service"];
  readonly settings: ServerSettingsService["Service"] | undefined;
}) => {
  const { client, settings } = input;
  const verifiedFunding = Effect.fnUntraced(function* (
    policy: ProviderAdapter.ProviderAdapterV2RuntimePolicy | undefined,
    config: unknown,
  ) {
    const marked = policy?.routerDelegate || policy?.routerWorker;
    const hub =
      marked && settings !== undefined
        ? yield* settings.getSettings.pipe(
            Effect.map(({ usageLimitSources }) =>
              isConfiguredRouterHub(codexRouteBaseUrl(config), usageLimitSources),
            ),
            Effect.orElseSucceed(() => false),
          )
        : false;
    return codexRouterHeaderKey(policy, hub);
  });
  // An admitted turn launches from the config admission read, never its own read.
  const workspaceConfig = Effect.fn("CodexAdapterV2.workspaceConfig")(function* (
    cwd: string | null | undefined,
    admitted: ProviderAdapter.ProviderAdapterV2RuntimePolicy["codexAdmission"],
  ) {
    if (admitted === undefined) {
      const response = yield* client.request("config/read", {
        ...(cwd == null ? {} : { cwd }),
        includeLayers: false,
      });
      return response.config;
    }
    if (admitted.config === undefined) return yield* new CodexAdmissionConfigUnavailableError();
    return yield* decodeAdmittedConfig(admitted.config).pipe(
      Effect.mapError((cause) => new CodexAdmissionConfigUnavailableError({ cause })),
    );
  });
  return { verifiedFunding, workspaceConfig };
};
