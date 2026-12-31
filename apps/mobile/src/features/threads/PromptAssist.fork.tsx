import { View } from "react-native";
import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { msg, useMessages } from "gt-react-native";
import { appAtomRegistry } from "../../state/atom-registry";
import { uuidv4 as uuid } from "../../lib/uuid";
import { alert } from "../../components/ui/Dialog";
import { tryCopyTextWithHaptic as copyText } from "../../lib/copyTextWithHaptic";
import { useAtomValue } from "@effect/atom-react";
import { useEffect, useState } from "react";
import {
  createMobilePromptAssist,
  type MobileAssistInput,
} from "@t3tools/client-runtime/mobile-prompt-assist";
import { chooseAsker, type QuestionAsker } from "@t3tools/client-runtime/prompt-helper";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { threadEnvironment, environmentThreadDetails } from "../../state/threads";
import { serverEnvironment } from "../../state/server";

export const assist = createMobilePromptAssist(
  appAtomRegistry,
  threadEnvironment,
  environmentThreadDetails,
  serverEnvironment,
  uuid,
);

export function usePromptQuestions(
  ref: ScopedThreadRef,
  main: boolean,
  projectId: MobileAssistInput["projectId"],
) {
  const progress = useAtomValue(assist.progress(ref));
  const status = progress?.run.projectId === projectId ? progress : null;
  const helper = !!status?.question;
  const owner = ref.environmentId + ":" + ref.threadId;
  const [shown, setShown] = useState<{ owner: string; asker: QuestionAsker | null }>({
    owner,
    asker: null,
  });
  const asking = chooseAsker({ main, helper }, shown.owner === owner ? shown.asker : null);
  if (owner !== shown.owner || asking !== shown.asker) setShown({ owner, asker: asking });
  const selected =
    asking === "helper" && status?.question ? { ref: status.ref, request: status.question } : null;
  const m = useMessages();
  const label = asking === "helper" ? m(msg("Prompt helper")) : m(msg("Main agent"));
  const switchAgent = () => setShown({ owner, asker: asking === "helper" ? "main" : "helper" });
  const header =
    asking && (helper || status) ? (
      <View className="flex-row flex-wrap items-center">
        {main && !helper && status ? (
          <View className="w-full flex-row items-center gap-2">
            <Text className="text-sm text-foreground">{m(msg("Help me write"))}</Text>
            <Text className="flex-1 text-sm text-foreground" numberOfLines={1}>
              {status.steps.at(-1)}
            </Text>
            <Button
              size="compact"
              label={m(msg("Stop"))}
              tone="text"
              onPress={() => {
                if (appAtomRegistry.get(assist.run(ref)) === status.run) assist.stop(ref);
              }}
            />
          </View>
        ) : null}
        <Text className="text-sm text-foreground">{label}</Text>
        {main && helper ? (
          <Button size="compact" label={m(msg("Switch"))} tone="text" onPress={switchAgent} />
        ) : null}
      </View>
    ) : null;
  return { header, selected };
}

export function PromptAssist({ input }: { input: MobileAssistInput }) {
  const m = useMessages();
  const run = useAtomValue(assist.run(input.ref));
  const status = useAtomValue(assist.progress(input.ref));
  const [expanded, setExpanded] = useState(false);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- apply an asynchronous reply only when its own draft can accept it
  useEffect(() => {
    if (run && (!status?.question || run.projectId !== input.projectId)) assist.settle(input, m);
  }, [input, m, run, status]);
  const { actions, lines } = assist.presentation(input, run, m, copyText, alert);
  if (status?.steps.length) {
    lines.push(...status.steps.slice(expanded ? -5 : -1));
    if (status.steps.length > 1)
      actions.push({
        label: expanded ? m(msg("Hide activity")) : m(msg("Show activity")),
        onPress: () => setExpanded(!expanded),
      });
  }
  if (!actions.length && !lines.length) return null;
  return (
    <View className="px-3">
      {[...new Set(lines)].map((line) => (
        <Text
          key={line}
          className="text-sm text-foreground"
          numberOfLines={lines.length > 1 ? 2 : 4}
        >
          {line}
        </Text>
      ))}
      <View className="flex-row flex-wrap items-center">
        {actions.map((action) => (
          <Button key={action.label} size="compact" tone="text" {...action} />
        ))}
      </View>
    </View>
  );
}
