import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  threadListHeadingLabel,
  threadListNeedsUser,
  type ThreadListLeadRow,
  type ThreadListLeadHeading,
  type ThreadListReportFolderListItem,
} from "@t3tools/client-runtime/state/thread-list-report-folders";
import { threadHasUnseenCompletion } from "@t3tools/client-runtime/state/thread-list";
import { msg, part, plural } from "gt-i18n";
import { Text, View } from "nitro-ui-renderer";
import type { ReactNode } from "react";

import { useMessages } from "../../i18n/messages.ts";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { useTheme } from "../../ui/theme.ts";
import { NeedsAttentionTimeLeft } from "./NeedsAttentionTimeLeft.fork.tsx";

function UnreadAnswer() {
  const theme = useTheme();
  const m = useMessages();
  return (
    <View layout={{ width: 7, height: 7 }} style={{ cornerRadius: 4, background: theme.online }}>
      {/* Nitro View has no accessibility label. Use the same clear label as Pressable. */}
      <Text
        iosRenderer="label"
        fontSize={12}
        color="#00000000"
        numberOfLines={1}
        layout={{ position: "absolute", left: 0, right: 0, top: 0, bottom: 0 }}
      >
        {m(msg("Unread answer"))}
      </Text>
    </View>
  );
}

const ROLLUP = {
  approval: "hand.raised.fill",
  input: "questionmark.circle.fill",
  request: "person.fill",
  limited: "exclamationmark.circle.fill",
  failed: "exclamationmark.circle.fill",
  done: "checkmark.circle.fill",
  working: "circle.dashed",
};

export function ThreadListGroupingHeader(props: {
  readonly item: ThreadListLeadHeading | ThreadListReportFolderListItem;
  readonly sidebarPane: boolean;
  readonly onToggle: () => void;
}) {
  const theme = useTheme();
  const m = useMessages();
  const { item } = props;
  const color = props.sidebarPane ? theme.drawerForegroundMuted : theme.muted;
  const folder = item.type === "list-report-folder";
  const label = folder
    ? m(
        msg`${plural({ count: item.count }, { one: part`${{ count: item.count }} reporting thread`, other: part`${{ count: item.count }} reporting threads` })}`,
      )
    : threadListHeadingLabel(item.section, m);
  const body = (
    <View
      layout={{
        flexDirection: "row",
        alignItems: "center",
        minHeight: 40,
        gap: 8,
        paddingLeft: folder || item.section === "done" ? 36 : 20,
        paddingRight: 20,
      }}
    >
      {item.expanded !== undefined ? (
        <Icon name={item.expanded ? "chevron.down" : "chevron.right"} size={12} color={color} />
      ) : null}
      <Text fontSize={13} fontWeight="medium" color={color} layout={{ flex: 1 }} numberOfLines={1}>
        {label}
      </Text>
      {folder && item.rollup !== null ? (
        <Icon
          name={ROLLUP[item.rollup]}
          size={14}
          color={
            item.rollup === "failed"
              ? theme.danger
              : item.rollup === "done"
                ? theme.done
                : item.rollup === "working"
                  ? theme.working
                  : theme.warningForeground
          }
        />
      ) : null}
      {!folder && item.unread ? <UnreadAnswer /> : null}
      {!folder && item.count !== undefined ? (
        <Text fontSize={13} color={color}>
          {String(item.count)}
        </Text>
      ) : null}
    </View>
  );
  return item.expanded === undefined ? (
    body
  ) : (
    <Pressable onPress={props.onToggle}>{body}</Pressable>
  );
}

export function ThreadListLeadContent(props: {
  readonly thread: EnvironmentThreadShell;
  readonly placement: ThreadListLeadRow;
  readonly foreground: string;
  readonly muted: string;
  readonly icon: ReactNode;
  readonly status: ReactNode;
}) {
  const m = useMessages();
  const { thread, placement } = props;
  const detail = placement.kind === "needs-you" ? threadListNeedsUser(thread, m) : null;
  return (
    <View layout={{ gap: 4, minHeight: 26, justifyContent: "center" }}>
      <View layout={{ flexDirection: "row", gap: 8, alignItems: "center" }}>
        {props.icon}
        <Text
          layout={{ flex: 1 }}
          fontSize={16}
          lineHeight={23}
          fontWeight="medium"
          numberOfLines={1}
          color={props.foreground}
        >
          {thread.title}
        </Text>
        {placement.kind === "lead" && placement.runningCount > 0 ? (
          <Text fontSize={14} color={props.muted}>{`(${placement.runningCount})`}</Text>
        ) : null}
        {thread.lead === true && threadHasUnseenCompletion(thread) ? <UnreadAnswer /> : null}
        {props.status}
      </View>
      {detail ? (
        <View layout={{ flexDirection: "row", gap: 6, alignItems: "center" }}>
          <Text layout={{ flex: 1 }} fontSize={13} numberOfLines={2} color={props.muted}>
            {detail.reason}
          </Text>
          {detail.deadline ? (
            <NeedsAttentionTimeLeft deadline={detail.deadline} color={props.muted} />
          ) : null}
          {placement.kind === "needs-you" && placement.leadTitle ? (
            <Text
              layout={{ flex: 0.55 }}
              fontSize={13}
              numberOfLines={1}
              fontWeight="medium"
              color={props.muted}
            >
              {placement.leadTitle}
            </Text>
          ) : null}
        </View>
      ) : null}
    </View>
  );
}

export function ReportChildIndent(props: { readonly children: ReactNode }) {
  return <View layout={{ paddingLeft: 16 }}>{props.children}</View>;
}
