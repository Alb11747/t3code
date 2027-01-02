import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import {
  createThreadUsageRequest,
  noThreadUsageAccess,
  threadUsageSections,
  type ThreadUsageRequest,
  type mobileUsagePanelLayout,
} from "@t3tools/client-runtime/thread-usage";
import { AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { msg, useMessages } from "gt-react-native";
import { useLayoutEffect, useState } from "react";
import { Keyboard, Pressable, ScrollView, View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { SymbolView } from "../../components/ui/AppSymbol";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";

export function useThreadUsage(environmentId: EnvironmentId, threadId: ThreadId | null) {
  const [request, setRequest] = useState<ThreadUsageRequest | null>(null);
  const current = request?.environmentId === environmentId && request.threadId === threadId;
  if (request && !current) setRequest(null);
  return {
    open: () =>
      setRequest(createThreadUsageRequest(serverEnvironment.threadUsage, environmentId, threadId)),
    request: current ? request : null,
    close: () => setRequest(null),
  };
}

export function ThreadUsageCard({
  request,
  layout,
  onClose,
}: {
  request: ThreadUsageRequest;
  layout: ReturnType<typeof mobileUsagePanelLayout>;
  onClose: () => void;
}) {
  const m = useMessages();
  const allowed = useEnvironmentScope(request.environmentId, AuthOrchestrationReadScope);
  const atom = allowed ? request.atom : noThreadUsageAccess;
  const result = useAtomValue(atom);
  const refresh = useAtomRefresh(atom);
  const { maxHeight, fits, dismissKeyboard } = layout;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- the native keyboard may need to close once when the report first lays out
  useLayoutEffect(() => {
    request.onPanelLayout(dismissKeyboard, Keyboard.dismiss);
  }, [request, dismissKeyboard]);
  if (!fits) return null;
  return (
    <View className="overflow-hidden rounded-[20px] bg-card" style={{ maxHeight }}>
      <View className="h-[44px] shrink-0 flex-row items-center gap-3 px-4">
        <Text numberOfLines={1} className="min-w-0 flex-1 text-base font-t3-bold text-foreground">
          {m(msg("Thread usage"))}
        </Text>
        {allowed && request.threadId !== null ? (
          <Pressable
            onPress={refresh}
            disabled={result.waiting}
            accessibilityRole="button"
            accessibilityLabel={m(msg("Refresh"))}
            className="p-2 active:opacity-60"
          >
            <SymbolView
              name="arrow.clockwise"
              size={16}
              tintColorClassName="accent-icon-muted"
              type="monochrome"
            />
          </Pressable>
        ) : null}
        <Pressable
          onPress={onClose}
          accessibilityRole="button"
          accessibilityLabel={m(msg("Close"))}
          className="p-2 active:opacity-60"
        >
          <SymbolView
            name="xmark"
            size={16}
            tintColorClassName="accent-icon-muted"
            type="monochrome"
          />
        </Pressable>
      </View>
      <ScrollView
        style={{ flexGrow: 0, flexShrink: 1 }}
        nestedScrollEnabled
        keyboardShouldPersistTaps="handled"
      >
        {threadUsageSections(result, allowed, m).map(({ title, body }) => (
          <View key={title} className="gap-1 px-4 pb-3">
            {title ? <Text className="text-sm font-t3-bold text-foreground">{title}</Text> : null}
            <Text className="text-sm text-foreground-muted">{body}</Text>
          </View>
        ))}
      </ScrollView>
    </View>
  );
}
