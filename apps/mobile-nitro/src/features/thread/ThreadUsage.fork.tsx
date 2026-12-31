import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import {
  createThreadUsageRequest,
  noThreadUsageAccess,
  threadUsageSections,
  type ThreadUsageRequest,
} from "@t3tools/client-runtime/thread-usage";
import { AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { msg } from "gt-i18n";
import { ScrollView, ScrollViewContent, Text, View } from "nitro-ui-renderer";
import { useState } from "react";

import { useMessages } from "../../i18n/messages.ts";
import { serverEnvironment, useEnvironmentScope } from "../../state/server.ts";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { useTheme } from "../../ui/theme.ts";

export function useThreadUsage(environmentId: EnvironmentId, threadId: ThreadId | null) {
  const [request, setRequest] = useState<ThreadUsageRequest | null>(null);
  const current = request?.environmentId === environmentId && request.threadId === threadId;
  if (request && !current) setRequest(null);
  return {
    open: () =>
      setRequest(createThreadUsageRequest(serverEnvironment.threadUsage, environmentId, threadId)),
    card: current ? <ThreadUsageCard request={request} onClose={() => setRequest(null)} /> : null,
  };
}

function ThreadUsageCard({
  request,
  onClose,
}: {
  request: ThreadUsageRequest;
  onClose: () => void;
}) {
  const m = useMessages();
  const theme = useTheme();
  const allowed = useEnvironmentScope(request.environmentId, AuthOrchestrationReadScope);
  const atom = allowed ? request.atom : noThreadUsageAccess;
  const result = useAtomValue(atom);
  const refresh = useAtomRefresh(atom);
  return (
    <View
      layout={{ marginLeft: 12, marginRight: 12, overflow: "hidden" }}
      style={{ background: theme.groupedCard, cornerRadius: 20, cornerCurve: "continuous" }}
    >
      <View
        layout={{
          flexDirection: "row",
          alignItems: "center",
          gap: 8,
          paddingLeft: 16,
          paddingRight: 12,
          paddingTop: 8,
          paddingBottom: 8,
        }}
      >
        <Text
          fontSize={16}
          fontWeight="medium"
          color={theme.foreground}
          numberOfLines={0}
          layout={{ flex: 1 }}
        >
          {m(msg("Thread usage"))}
        </Text>
        {allowed && request.threadId !== null ? (
          <Pressable
            onPress={refresh}
            disabled={result.waiting}
            accessibilityTitle={m(msg("Refresh"))}
            layout={{ padding: 8 }}
          >
            <Icon name="arrow.clockwise" size={16} color={theme.muted} />
          </Pressable>
        ) : null}
        <Pressable onPress={onClose} accessibilityTitle={m(msg("Close"))} layout={{ padding: 8 }}>
          <Icon name="xmark" size={16} color={theme.muted} />
        </Pressable>
      </View>
      <ScrollView layout={{ flex: undefined, maxHeight: 218 }}>
        <ScrollViewContent
          layout={{
            flexDirection: "column",
            paddingLeft: 16,
            paddingRight: 16,
            paddingBottom: 12,
            gap: 12,
          }}
        >
          {threadUsageSections(result, allowed, m).map(({ title, body }) => (
            <View key={title} layout={{ gap: 4 }}>
              {title ? (
                <Text fontSize={14} fontWeight="medium" color={theme.foreground} numberOfLines={0}>
                  {title}
                </Text>
              ) : null}
              <Text fontSize={14} color={theme.secondary} numberOfLines={0}>
                {body}
              </Text>
            </View>
          ))}
        </ScrollViewContent>
      </ScrollView>
    </View>
  );
}
