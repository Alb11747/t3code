import type { ThreadStructure } from "@t3tools/client-runtime/state/models";
import { threadLimitRows } from "@t3tools/client-runtime/state/thread-compaction-limits";
import type { ServerConfig } from "@t3tools/contracts/server";
import { formatTokens } from "@t3tools/shared/usageFormat";
import { T, useLocale, useMessages } from "gt-react-native";
import { View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";

/** Fork: the compaction limits the thread or a rule sets, where the thread's settings are. */
export function ThreadCompactionLimitsSection(props: {
  readonly projection: ThreadStructure | undefined;
  readonly config: ServerConfig | null;
}) {
  const m = useMessages();
  const locale = useLocale();
  if (props.projection === undefined) return null;
  const rows = threadLimitRows(
    props.projection,
    props.config,
    (tokens) => formatTokens(tokens, locale),
    m,
  );
  if (rows.length === 0) return null;
  return (
    <View className="mt-7 gap-2">
      <Text className="mx-4 text-sm text-foreground-muted">
        <T>Compaction limits</T>
      </Text>
      <View className="mx-4 gap-3 rounded-2xl bg-grouped-card px-4 py-3">
        {rows.map((row) => (
          <View key={row.name} accessible className="gap-1">
            <View className="flex-row items-center justify-between gap-3">
              <Text className="text-sm font-t3-medium text-foreground">{row.label}</Text>
              <Text className="text-sm text-foreground">{row.value}</Text>
            </View>
            <Text className="text-xs text-foreground-muted">{row.source}</Text>
            {row.warning === null ? null : (
              <Text className="text-xs text-warning-foreground">{row.warning}</Text>
            )}
          </View>
        ))}
      </View>
    </View>
  );
}
