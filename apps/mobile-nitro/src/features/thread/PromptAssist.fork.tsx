import { useHardwareKeyboardCommand } from "../keyboard/hardwareKeyboardCommands.ts";
import { Text, View } from "nitro-ui-renderer";
import { Button } from "../../ui/Button.tsx";
import { useTheme } from "../../ui/theme.ts";
import { msg } from "gt-i18n";
import { useMessages } from "../../i18n/messages.ts";
import { alert, copyText } from "../../ui/uikit.ts";
import { useAtomValue } from "@effect/atom-react";
import { useEffect, useState } from "react";
import { type MobileAssistInput } from "@t3tools/client-runtime/mobile-prompt-assist";
import { chooseAsker, type QuestionAsker } from "@t3tools/client-runtime/prompt-helper";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";

import { assist } from "../../state/mobilePromptAssist.fork.ts";
export { assist };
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
  const theme = useTheme();
  const label = asking === "helper" ? m(msg("Prompt helper")) : m(msg("Main agent"));
  const switchAgent = () => setShown({ owner, asker: asking === "helper" ? "main" : "helper" });
  const header =
    asking && (helper || status) ? (
      <View layout={{ flexDirection: "row", alignItems: "center", flexWrap: "wrap" }}>
        <Text fontSize={13} color={theme.foreground}>
          {label}
        </Text>
        {main && helper ? (
          <Button compact label={m(msg("Switch"))} tone="text" onPress={switchAgent} />
        ) : null}
      </View>
    ) : null;
  return { header, selected };
}

export function PromptAssist({ input }: { input: MobileAssistInput }) {
  const m = useMessages();
  const theme = useTheme();
  const run = useAtomValue(assist.run(input.ref));
  const status = useAtomValue(assist.progress(input.ref));
  const [expanded, setExpanded] = useState(false);
  useEffect(() => {
    if (run && (!status?.question || run.projectId !== input.projectId)) assist.settle(input, m);
  }, [input, m, run, status]);
  const { actions, lines } = assist.presentation(input, run, m, copyText, alert);
  const commands = actions.flatMap((action) => (action.command ? [action.command] : []));
  useHardwareKeyboardCommand(commands, (command) => {
    actions.find((action) => action.command === command)?.onPress();
  });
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
    <View layout={{ paddingLeft: 12, paddingRight: 12 }}>
      {[...new Set(lines)].map((line) => (
        <Text
          key={line}
          fontSize={13}
          color={theme.foreground}
          numberOfLines={lines.length > 1 ? 2 : 4}
        >
          {line}
        </Text>
      ))}
      <View layout={{ flexDirection: "row", alignItems: "center", flexWrap: "wrap" }}>
        {actions.map((action) => (
          <Button
            key={action.label}
            compact
            tone="text"
            label={action.label}
            onPress={action.onPress}
          />
        ))}
      </View>
    </View>
  );
}
