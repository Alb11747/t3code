import { useGT } from "gt-react";

import { ScopedSwitch } from "./ScopedSwitch";
import { useSettingsScope } from "./SettingsScopeContext";
import { SettingsRow } from "./settingsLayout";
import { useScopedSettings, useUpdateScopedSettings } from "./useScopedSettings";

/**
 * Sits under "Delete old tool calls". A server that ignores this setting would delete for good, so
 * the row shows only where every selected machine honors it.
 */
export function KeepDeletedToolCallsRow() {
  const { scope, connectedEnvironments } = useSettingsScope();
  const settings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  const gt = useGT();
  if (
    scope.kind === "project" ||
    scope.kind === "checkout" ||
    connectedEnvironments.length === 0 ||
    connectedEnvironments.some(
      (environment) =>
        environment.serverConfig?.environment.capabilities.keepDeletedToolCalls !== true,
    )
  )
    return null;
  return (
    <SettingsRow
      serverScoped
      title={gt`Keep a copy of deleted tool calls`}
      settingKeys={["keepDeletedToolCalls"]}
      description={gt`Save tool calls to compressed files beside the database before Delete old tool calls removes them. They come back when you open the thread. Deleting a thread deletes its files. Database backups do not include them.`}
      control={
        <ScopedSwitch
          settingKeys={["keepDeletedToolCalls"]}
          checked={settings.keepDeletedToolCalls}
          onCheckedChange={(checked) => updateSettings({ keepDeletedToolCalls: Boolean(checked) })}
          aria-label={gt`Keep a copy of deleted tool calls`}
        />
      }
    />
  );
}
