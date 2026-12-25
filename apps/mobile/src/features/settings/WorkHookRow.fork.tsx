import { AuthProvidersManageScope } from "@t3tools/contracts/auth";
import type { ServerSettingsPatch } from "@t3tools/contracts/settings";
import { useGT } from "gt-react-native";

import * as Dialog from "../../components/ui/Dialog";
import { useEnvironmentsWithScope } from "../../state/session";
import { SettingsRow } from "./components/SettingsRow";
import { type ScopedMobileSettingsTarget, uniformMobileSetting } from "./settings-scoped-server";

/** Fork: the file that decides whether an agent may start work. The server runs it as code. */
export function WorkHookRow(props: {
  readonly targets: ReadonlyArray<ScopedMobileSettingsTarget>;
  readonly disabled: boolean;
  readonly write: (patch: ServerSettingsPatch) => void;
}) {
  const gt = useGT();
  const { targets, write } = props;
  const environments = targets.map((target) => target.environment);
  const admins = useEnvironmentsWithScope(environments, AuthProvidersManageScope);
  // An older server would drop the path without an error.
  if (!environments.every((entry) => entry.serverConfig.environment.capabilities.agentWorkHook))
    return null;
  const path = uniformMobileSetting(targets, "agentWorkHook");
  const help = gt`A JavaScript file on this server's machine that decides whether an agent or a schedule may start work on a model. Messages you send in the app and notices about finished work always run. Leave empty to turn it off.`;
  return (
    <SettingsRow
      icon="doc.text"
      label={gt`Work hook file`}
      // Below the label, where a long path is not cut off.
      value={`${path === null ? gt`Mixed` : path || gt({ context: "setting state" })`Off`}\n${help}`}
      valuePosition="below"
      disabled={props.disabled || !environments.every((entry) => admins.has(entry.environmentId))}
      onPress={() =>
        void Dialog.prompt({
          title: gt`Work hook file`,
          initialValue: path ?? "",
          confirmText: gt`Save`,
          onConfirm: (value) => {
            const next = value.trim();
            if (next !== (path ?? "")) write({ agentWorkHook: next });
          },
        })
      }
    />
  );
}
