import { useAtomValue } from "@effect/atom-react";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { T, useGT } from "gt-react-native";
import { View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { mobilePreferencesAtom, saveMobilePreferences } from "../../state/preferences";
import { useAtomCommand } from "../../state/use-atom-command";
import { SettingsSection } from "./components/SettingsSection";
import { SettingsSwitchRow } from "./components/SettingsSwitchRow";

/** Fork: turns reporting-thread folders in thread lists on or off, like the web setting. */
export function ReportFolderSettings() {
  const gt = useGT();
  const savePreferences = useAtomCommand(saveMobilePreferences);
  const preferences = useAtomValue(mobilePreferencesAtom);
  const enabled =
    AsyncResult.isSuccess(preferences) &&
    preferences.value.threadListReportFoldersEnabled !== false;

  return (
    <View className="gap-3">
      <SettingsSection>
        <SettingsSwitchRow
          icon="folder.fill"
          label={gt`Reporting thread folders`}
          value={enabled}
          disabled={!AsyncResult.isSuccess(preferences)}
          onValueChange={(value) => {
            void savePreferences({ threadListReportFoldersEnabled: value });
          }}
        />
      </SettingsSection>
      <Text className="px-2 text-sm text-foreground-muted">
        <T>
          Fold threads that report to another thread into a folder under it. A thread that needs you
          also shows at the top level.
        </T>
      </Text>
    </View>
  );
}
