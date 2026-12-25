import {
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
} from "@t3tools/contracts/orchestratorMcp";
import * as Schema from "effect/Schema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ServerEnvironment from "../../../environment/ServerEnvironment.ts";
import * as ThreadCommandExecutor from "../../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as Settings from "../../../serverSettings.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const shared = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ServerEnvironment.ServerEnvironment,
    Settings.ServerSettingsService,
    ThreadCommandExecutor.ThreadCommandExecutor,
  ],
};

/** Fork: every server setting, as settings.json holds it. */
const SettingsReadTool = Tool.make("t3_settings_read", {
  ...shared,
  description:
    'Read this server\'s settings.json. A saved secret shows as `{ stored: true }`; a sensitive environment or MCP value is empty with `valueRedacted: true`. `path` narrows it, e.g. `["providerInstances", "codex", "config"]`.',
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    path: Schema.optionalKey(Schema.Array(Schema.String)),
  }),
  success: Schema.Struct({ value: Schema.Unknown }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const SettingsUpdateTool = Tool.make("t3_settings_update", {
  ...shared,
  description:
    "Change server settings with a JSON merge patch over settings.json: objects merge, `null` removes. Credentials except a usage source's key, commands T3 runs except the work hook, permissions, remote access, and settings that delete data, hide threads or allow spending stay the user's: a patch touching them is refused whole, so ask the user. Tell the user what you changed. Live full-access or default caller only.",
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    patch: Schema.Record(Schema.String, Schema.Unknown),
  }),
  success: Schema.Struct({ changed: Schema.Unknown }),
}).annotate(Tool.Destructive, true);

export const SettingsToolkit = Toolkit.make(SettingsReadTool, SettingsUpdateTool);
