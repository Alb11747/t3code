import { useAtomValue } from "@effect/atom-react";
import { toggleReportFolderExpanded } from "@t3tools/client-runtime/state/report-folders";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useMemo } from "react";

import { mobilePreferencesAtom, saveMobilePreferences } from "../../state/preferences";
import { useAtomCommand } from "../../state/use-atom-command";

const NO_KEYS: ReadonlyArray<string> = [];

/**
 * Fork: the open folders while thread lists fold reporting threads under their owner, else null.
 * Lists stay flat until preferences load.
 */
export function useThreadListV2ReportFolderPreferences() {
  const preferencesResult = useAtomValue(mobilePreferencesAtom);
  const loaded = AsyncResult.isSuccess(preferencesResult);
  const enabled = loaded && preferencesResult.value.threadListReportFoldersEnabled !== false;
  const expanded = loaded
    ? (preferencesResult.value.threadListReportFoldersExpanded ?? NO_KEYS)
    : NO_KEYS;
  return useMemo(
    () => (enabled ? { expandedOwnerKeys: new Set(expanded) } : null),
    [enabled, expanded],
  );
}

export function useToggleThreadListReportFolder() {
  const savePreferences = useAtomCommand(saveMobilePreferences);
  // Transforms read optimistic state so same-frame presses toggle twice.
  return (ownerKey: string) => {
    void savePreferences({
      transform: (current) => ({
        threadListReportFoldersExpanded: toggleReportFolderExpanded(
          current.threadListReportFoldersExpanded ?? NO_KEYS,
          ownerKey,
        ),
      }),
    });
  };
}
