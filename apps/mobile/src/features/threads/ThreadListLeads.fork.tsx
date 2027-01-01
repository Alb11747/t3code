import {
  threadListHeadingLabel,
  threadListLeadChange,
  type ThreadListLeadHeading,
  type ThreadListLeadRow,
  type threadListNeedsUser,
} from "@t3tools/client-runtime/state/thread-list-report-folders";
import {
  atomCommandFailureMessage,
  isAtomCommandInterrupted,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { useGT, useMessages } from "gt-react-native";
import type { ReactNode } from "react";
import { Pressable, View } from "react-native";

import * as Dialog from "../../components/ui/Dialog";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { cn } from "../../lib/cn";
import { NeedsAttentionTimeLeft } from "./NeedsAttentionTimeLeft.fork";

export function useToggleThreadLead() {
  const updateMetadata = useAtomCommand(threadEnvironment.updateMetadata, { reportFailure: false });
  const gt = useGT();
  const m = useMessages();
  return async (thread: EnvironmentThreadShell) => {
    const result = await updateMetadata(threadListLeadChange(thread));
    if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
      Dialog.alert(gt`Failed to update the lead mark`, atomCommandFailureMessage(result, m));
    }
  };
}

function UnreadAnswer() {
  const gt = useGT();
  return (
    <View
      accessibilityLabel={gt`Unread answer`}
      className="size-2 rounded-full bg-adaptive-emerald-600-400"
    />
  );
}

export function ThreadListLeadHeader(props: {
  readonly item: ThreadListLeadHeading;
  readonly sidebar?: boolean;
  readonly onToggle: (heading: ThreadListLeadHeading) => void;
}) {
  const { item } = props;
  const color = props.sidebar ? "text-drawer-foreground-muted" : "text-foreground-muted";
  const label = threadListHeadingLabel(item.section, useMessages());
  const content = (
    <View
      className={cn("min-h-10 flex-row items-center gap-2 px-5", item.section === "done" && "pl-9")}
    >
      {item.expanded !== undefined ? (
        <SymbolView
          name="chevron.right"
          size={12}
          tintColorClassName={
            props.sidebar ? "accent-drawer-foreground-muted" : "accent-foreground-muted"
          }
          type="monochrome"
          style={{ transform: [{ rotate: item.expanded ? "90deg" : "0deg" }] }}
        />
      ) : null}
      <Text className={cn("flex-1 font-t3-medium text-sm", color)}>{label}</Text>
      {item.unread ? <UnreadAnswer /> : null}
      {item.count !== undefined ? (
        <Text className={cn("text-sm tabular-nums", color)}>{item.count}</Text>
      ) : null}
    </View>
  );
  return item.expanded !== undefined ? (
    <Pressable
      accessibilityRole="button"
      accessibilityState={{ expanded: item.expanded === true }}
      onPress={() => props.onToggle(item)}
    >
      {content}
    </Pressable>
  ) : (
    content
  );
}

export function ThreadListLeadContent(props: {
  readonly placement: ThreadListLeadRow;
  readonly title: string;
  readonly titleClass: string;
  readonly mutedClass: string;
  readonly icon: ReactNode;
  readonly status: ReactNode;
  readonly unread: boolean;
  readonly detail: ReturnType<typeof threadListNeedsUser> | null;
}) {
  const { placement, detail } = props;
  const leadTitle = placement.kind === "needs-you" ? placement.leadTitle : undefined;
  return (
    <View className="min-h-7 justify-center gap-1">
      <View className="flex-row items-center gap-2">
        {props.icon}
        <Text
          className={cn("min-w-0 flex-1 text-base font-t3-medium", props.titleClass)}
          numberOfLines={1}
        >
          {props.title}
        </Text>
        {placement.kind === "lead" && placement.runningCount > 0 ? (
          <Text className={cn("text-sm tabular-nums", props.mutedClass)}>
            ({placement.runningCount})
          </Text>
        ) : null}
        {props.unread ? <UnreadAnswer /> : null}
        {props.status}
      </View>
      {detail ? (
        <View className="flex-row items-center gap-1.5">
          <Text className={cn("min-w-0 flex-1 text-xs", props.mutedClass)} numberOfLines={2}>
            {detail.reason}
          </Text>
          {detail.deadline ? (
            <Text className={cn("text-xs tabular-nums", props.mutedClass)}>
              <NeedsAttentionTimeLeft deadline={detail.deadline} />
            </Text>
          ) : null}
          {leadTitle ? (
            <Text
              className={cn("max-w-[35%] text-xs font-t3-medium", props.mutedClass)}
              numberOfLines={1}
            >
              {leadTitle}
            </Text>
          ) : null}
        </View>
      ) : null}
    </View>
  );
}
