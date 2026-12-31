import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import {
  createThreadUsageRequest,
  mobileUsagePanelLayout,
  noThreadUsageAccess,
  threadUsageSections,
  type ThreadUsageRequest,
} from "@t3tools/client-runtime/thread-usage";
import { AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { msg } from "gt-i18n";
import { ScrollView, ScrollViewContent, Text, useKeyboardInset, View } from "nitro-ui-renderer";
import { useLayoutEffect, useState } from "react";
import { dismissKeyboard } from "../../ui/uikit.ts";

import { useMessages } from "../../i18n/messages.ts";
import { serverEnvironment, useEnvironmentScope } from "../../state/server.ts";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { useTheme } from "../../ui/theme.ts";
import { useSafeArea } from "../../ui/safeArea.ts";
import { useScreenSize } from "./embedWidth.ts";

// KeyboardInset lifts the composer by the docked keyboard overlap above its
// bottom inset. Subscribe only in the visible panels, not in the editor.
function useComposerPanelLayout(composerHeight: number) {
  const { height } = useScreenSize();
  const { top } = useSafeArea("top");
  const keyboardHeight = useKeyboardInset();
  return mobileUsagePanelLayout({
    screenHeight: height,
    headerHeight: top,
    keyboardHeight,
    composerHeight,
    gap: 6,
  });
}

export function useComposerPanelHeight(composerHeight: number) {
  return useComposerPanelLayout(composerHeight).maxHeight;
}

export function useThreadUsage(
  environmentId: EnvironmentId,
  threadId: ThreadId | null,
  onOpen: () => void,
) {
  const [request, setRequest] = useState<ThreadUsageRequest | null>(null);
  const current = request?.environmentId === environmentId && request.threadId === threadId;
  if (request && !current) setRequest(null);
  return {
    open: () => {
      onOpen();
      setRequest(createThreadUsageRequest(serverEnvironment.threadUsage, environmentId, threadId));
    },
    request: current ? request : null,
    close: () => setRequest(null),
  };
}

export function ThreadUsageCard({
  request,
  composerHeight,
  hidden,
  onClose,
}: {
  request: ThreadUsageRequest;
  composerHeight: number;
  hidden: boolean;
  onClose: () => void;
}) {
  const m = useMessages();
  const theme = useTheme();
  const allowed = useEnvironmentScope(request.environmentId, AuthOrchestrationReadScope);
  const atom = allowed ? request.atom : noThreadUsageAccess;
  const result = useAtomValue(atom);
  const refresh = useAtomRefresh(atom);
  const { maxHeight, fits, dismissKeyboard: needsRoom } = useComposerPanelLayout(composerHeight);
  useLayoutEffect(() => {
    request.onPanelLayout(!hidden && needsRoom, dismissKeyboard);
  }, [request, hidden, needsRoom]);
  // Keep the read mounted while suggestions temporarily borrow this space.
  if (hidden || !fits) return null;
  return (
    <View
      layout={{ marginLeft: 12, marginRight: 12, overflow: "hidden", maxHeight }}
      style={{ background: theme.groupedCard, cornerRadius: 20, cornerCurve: "continuous" }}
    >
      <View
        layout={{
          flexDirection: "row",
          alignItems: "center",
          gap: 8,
          paddingLeft: 16,
          paddingRight: 12,
          height: 44,
        }}
      >
        <Text
          fontSize={16}
          fontWeight="medium"
          color={theme.foreground}
          numberOfLines={1}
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
      <ScrollView layout={{ flex: undefined, flexShrink: 1 }}>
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
