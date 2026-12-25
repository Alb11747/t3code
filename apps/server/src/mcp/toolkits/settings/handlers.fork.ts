import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { ServerSettingsError } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";

import * as AgentSettings from "../../../agentSettings.fork.ts";
import * as Environment from "../../../environment/ServerEnvironment.ts";
import * as ThreadCommandExecutor from "../../../orchestration-v2/ThreadCommandExecutor.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { assertNotLinked } from "../../linkOrigin.ts";
import { readCaller } from "../../threadAccess.ts";
import { SettingsToolkit } from "./tools.fork.ts";

const thisEnvironment = Effect.gen(function* () {
  const context = yield* readCaller();
  // A linked caller reads settings through its own environment, never this one's.
  yield* assertNotLinked(context, "read this environment's settings");
  const descriptor = yield* (yield* Environment.ServerEnvironment).getDescriptor;
  if (descriptor.environmentId !== context.scope.environmentId) {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "This credential belongs to another environment.",
    });
  }
});

const failure = (error: AgentSettings.AgentSettingsError | ServerSettingsError) =>
  new OrchestratorMcpFailure({
    code:
      error._tag === "ServerSettingsError"
        ? "orchestration_error"
        : error.reason === "denied"
          ? "capability_denied"
          : "invalid_request",
    message: error.message,
  });

// Their RPC needs provider management, which an outside client's approval never includes.
const PROVIDER_MANAGED = ["agentWorkHook", "usageLimitSources"];

export const layer = McpToolAccess.toLayer(SettingsToolkit, {
  t3_settings_read: McpToolAccess.reads(({ path }) =>
    Effect.gen(function* () {
      yield* thisEnvironment;
      return { value: yield* AgentSettings.read(path ?? []).pipe(Effect.mapError(failure)) };
    }),
  ),
  t3_settings_update: McpToolAccess.writesEnvironment(({ patch }, check) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      if (PROVIDER_MANAGED.some((key) => Object.hasOwn(patch, key))) {
        yield* McpInvocationContext.requireThreadScope(
          scope,
          `Changing ${PROVIDER_MANAGED.join(" or ")}`,
        );
      }
      const executor = yield* ThreadCommandExecutor.ThreadCommandExecutor;
      const update = Effect.gen(function* () {
        // The turn may have ended, or the thread's modes changed, while this waited for the lock.
        yield* check;
        yield* thisEnvironment;
        return { changed: yield* AgentSettings.update(patch).pipe(Effect.mapError(failure)) };
      });
      return yield* scope.thread === undefined
        ? update
        : executor.withLock(scope.thread.threadId, update);
    }),
  ),
});
