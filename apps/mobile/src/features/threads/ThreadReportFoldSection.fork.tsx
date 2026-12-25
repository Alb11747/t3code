import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { reportFoldMenuState } from "@t3tools/client-runtime/state/report-folders";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { useGT } from "gt-react-native";
import { View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { ThemedSwitch } from "../../components/ui/ThemedSwitch";
import { useThreadShell, useThreadShells } from "../../state/entities";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";

/**
 * Fork: lets a coordinator list the threads that report to it at the top level of thread lists
 * instead of folding them under its row. Shows only for a thread something reports to.
 */
export function ThreadReportFoldSection(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  const gt = useGT();
  const thread = useThreadShell(scopeThreadRef(props.environmentId, props.threadId));
  const threads = useThreadShells();
  const updateMetadata = useAtomCommand(threadEnvironment.updateMetadata);
  const topLevel = thread === null ? undefined : reportFoldMenuState(thread, threads);
  if (topLevel === undefined) return null;
  const label = gt`Show reporting threads at top level`;
  return (
    <View className="mx-4 mt-7 overflow-hidden rounded-2xl bg-grouped-card">
      <View className="min-h-11 flex-row items-center justify-between bg-grouped-card px-4 py-1">
        <Text className="flex-1 text-sm font-t3-medium text-foreground">{label}</Text>
        <ThemedSwitch
          accessibilityLabel={label}
          value={topLevel}
          onValueChange={(value) => {
            void updateMetadata({
              environmentId: props.environmentId,
              input: { threadId: props.threadId, foldChildren: value ? false : null },
            });
          }}
        />
      </View>
    </View>
  );
}
