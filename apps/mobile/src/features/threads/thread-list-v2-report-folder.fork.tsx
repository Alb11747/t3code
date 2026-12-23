import type { ThreadListV2ReportRollup } from "@t3tools/client-runtime/state/thread-list-report-folders";
import { plural, part, useGT, useMessages } from "gt-react-native";
import { memo, type ReactNode } from "react";
import { Pressable, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { cn } from "../../lib/cn";
import { threadRowStatusLabel } from "./thread-list-items";
import { useToggleThreadListReportFolder } from "./use-thread-list-v2-report-folders.fork";

/**
 * Fork: the chevron and count under an owner's row that opens its reporting-thread folder. A
 * closed folder shows its most urgent hidden state, as the row would.
 */
export const ThreadListV2ReportFolderRow = memo(function ThreadListV2ReportFolderRow(props: {
  readonly ownerKey: string;
  readonly count: number;
  readonly expanded: boolean;
  readonly rollup: ThreadListV2ReportRollup | null;
  readonly pane?: "screen" | "sidebar";
}) {
  const gt = useGT();
  const m = useMessages();
  const toggle = useToggleThreadListReportFolder();
  const sidebarPane = props.pane === "sidebar";
  const status =
    props.rollup === null
      ? undefined
      : threadRowStatusLabel(props.rollup === "done" ? "ready" : props.rollup, {
          goalActive: false,
          unread: props.rollup === "done",
        });
  const statusText =
    status === undefined
      ? null
      : status.label === null
        ? gt({ context: "thread status" })`Working`
        : m(status.label);
  const countLabel = gt`${plural({ count: props.count }, { one: part`${{ count: props.count }} reporting thread`, other: part`${{ count: props.count }} reporting threads` })}`;
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={statusText === null ? countLabel : `${countLabel}, ${statusText}`}
      accessibilityHint={
        props.expanded ? gt`Collapses the reporting threads.` : gt`Expands the reporting threads.`
      }
      accessibilityState={{ expanded: props.expanded }}
      onPress={() => toggle(props.ownerKey)}
      className={cn(
        "flex-row items-center gap-1.5 py-1.5",
        sidebarPane ? "pl-6 pr-3" : "pl-8 pr-5",
      )}
      style={({ pressed }) => ({ opacity: pressed ? 0.6 : 1 })}
    >
      <SymbolView
        name="chevron.right"
        size={10}
        tintColorClassName={
          sidebarPane ? "accent-drawer-foreground-muted" : "accent-foreground-muted"
        }
        type="monochrome"
        style={{ transform: [{ rotate: props.expanded ? "90deg" : "0deg" }] }}
      />
      <Text
        className={cn(
          "text-xs font-t3-medium",
          sidebarPane ? "text-drawer-foreground-muted" : "text-foreground-muted",
        )}
      >
        {countLabel}
      </Text>
      {status === undefined ? null : (
        <View className="ml-1 flex-row items-center gap-1">
          <SymbolView
            name={status.icon}
            size={12}
            tintColorClassName={status.iconTintClassName}
            type="monochrome"
            weight="semibold"
          />
          {status.label === null ? null : (
            <Text className={cn("text-xs font-t3-bold", status.className)}>{m(status.label)}</Text>
          )}
        </View>
      )}
    </Pressable>
  );
});

/** Fork: indents a thread drawn inside its owner's folder. */
export function ThreadListV2ReportChildIndent(props: { readonly children: ReactNode }) {
  return <View className="pl-4">{props.children}</View>;
}
