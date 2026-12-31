import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import {
  accountChangeWaitCopy,
  activeKeepWarmHold,
  heldRunIsCompaction,
  keepWarmHoldActions,
  keepWarmHoldCopy,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import { threadContextTokens } from "@t3tools/client-runtime/state/context-window";
import type { ThreadStructure } from "@t3tools/client-runtime/state/models";
import {
  isAtomCommandInterrupted,
  runAtomCommand,
  squashAtomCommandFailure,
  type AtomCommandResult,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { deriveThreadStructureRuntime } from "@t3tools/client-runtime/state/thread-execution";
import { formatUpcomingTime } from "@t3tools/client-runtime/state/upcomingTime";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { RunId } from "@t3tools/contracts/baseSchemas";
import { isHoldAccount, type ClaudeKeepWarmAction } from "@t3tools/contracts/claudeKeepWarm.fork";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
} from "@t3tools/contracts/threadAccount.fork";
import { msg } from "gt-i18n";
import { type StackNavigationProp, useNavigation } from "nitro-ui-navigation";
import { Text, View } from "nitro-ui-renderer";
import { useState } from "react";

import { useMessages } from "../../i18n/messages.ts";
import type { DetailRoutes } from "../../routes.ts";
import { orchestrationEnvironment } from "../../state/orchestration.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { serverEnvironment, useEnvironmentScope } from "../../state/server.ts";
import { environmentThreadDetails, threadEnvironment } from "../../state/threads.ts";
import { Pressable } from "../../ui/Pressable.tsx";
import { colorWithAlpha, useTheme } from "../../ui/theme.ts";
import { chooseOption, confirmAlert, showAlert } from "../../ui/uikit.ts";
import { useNowMinuteMs } from "../usage/UsageLimits.tsx";
import { ThreadReleaseCard, refreshHoldRouting } from "../usage/UsageRouting.fork.tsx";
import {
  chooseHoldAccount,
  confirmHoldCompaction,
  holdAccountsAtom,
  noteHoldAccountChange,
  useHoldAccounts,
} from "./holdAccount.fork.ts";

function currentHold(projection: ThreadStructure | null) {
  if (!projection) return null;
  const activeRunId = deriveThreadStructureRuntime(projection)?.activeRunId ?? null;
  if (activeRunId === null) return null;
  const hold = activeKeepWarmHold(projection.turnItems, activeRunId);
  return hold === null
    ? activeRunId
    : {
        hold,
        activeRunId,
        contextTokens: threadContextTokens(projection),
        heldCompaction: heldRunIsCompaction(projection, activeRunId),
      };
}

interface CardProps {
  readonly thread: EnvironmentThreadShell;
  readonly threadRef: ScopedThreadRef;
  readonly onStop: (runId: RunId) => Promise<void>;
}

export function KeepWarmStallCard(props: CardProps) {
  const current = useAtomValue(
    environmentThreadDetails.structureValueAtom(props.threadRef, currentHold),
  );
  if (current === null || typeof current === "string")
    return <ThreadReleaseCard key={current} threadRef={props.threadRef} />;
  return <HoldCard key={current.activeRunId} {...props} {...current} />;
}

function HoldCard({
  thread,
  threadRef,
  onStop,
  activeRunId,
  hold,
  contextTokens,
  heldCompaction,
}: CardProps & Exclude<ReturnType<typeof currentHold>, RunId | null>) {
  const m = useMessages();
  const theme = useTheme();
  const now = useNowMinuteMs();
  const navigation = useNavigation<StackNavigationProp<DetailRoutes>>();
  const { environmentId, threadId } = threadRef;
  const accounts = useHoldAccounts(thread);
  const refresh = useAtomRefresh(holdAccountsAtom(thread));
  const permitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const canSet = useAtomValue(serverEnvironment.setThreadAccount.permissionAtom(environmentId));
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const [pending, setPending] = useState(false);
  const disabled = !canOperate || !permitted || pending;
  const snoozed =
    thread.snoozedUntil !== null && Date.parse(thread.snoozedUntil) === Date.parse(hold.resetAt);
  const time = (iso: string) => formatUpcomingTime(iso, now, m);
  const { title, description } = keepWarmHoldCopy(hold, time, m);
  const actions = keepWarmHoldActions({
    hold,
    accounts,
    model: thread.modelSelection.model,
    now,
    contextTokens,
    heldCompaction,
  });

  async function run(perform: () => Promise<AtomCommandResult<unknown, unknown> | undefined>) {
    if (disabled) return;
    setPending(true);
    try {
      const result = await perform();
      if (!result || isAtomCommandInterrupted(result)) return;
      if (result._tag === "Failure") {
        const cause = squashAtomCommandFailure(result);
        void showAlert(
          m(msg("Could not change the stalled thread.")),
          cause instanceof Error ? cause.message : m(msg("An error occurred.")),
        );
        return;
      }
      refreshHoldRouting(environmentId);
      if (result.value === "pin-may-linger") {
        void showAlert(
          m(
            msg(
              "The thread’s choice was updated. The previous account pin may still be active on the router.",
            ),
          ),
          "",
        );
      } else {
        const wait = accountChangeWaitCopy(result.value, m);
        if (wait) void showAlert(wait.title, wait.description);
      }
    } finally {
      setPending(false);
    }
  }

  const act = async (action: ClaudeKeepWarmAction) => {
    if (
      action === "release" &&
      !(await confirmAlert({
        title: m(msg`Run now until ${{ time: time(hold.resetAt) }}?`),
        message: m(
          msg(
            "This skips the router's reserve until the reset. If the account runs out before then, the thread can move to another account.",
          ),
        ),
        confirmTitle: m(msg("Run now")),
      }))
    )
      return;
    if (action === "compact" && !(await confirmHoldCompaction(thread, threadRef, accounts))) return;
    return runAtomCommand(
      appAtomRegistry,
      orchestrationEnvironment.claudeKeepWarmAction,
      {
        environmentId,
        input: {
          threadId,
          action,
          ...(action === "release" ? { untilReset: true } : {}),
          reportPinWarning: true,
          reportBackgroundWork: true,
        },
      },
      { reportFailure: false },
    );
  };

  const switchAccount = async (compact: boolean) => {
    if (!accounts || !canSet) return;
    const targets = compact
      ? actions.compactAndSwitch
      : accounts.accounts.filter((account) => !isHoldAccount(account, hold.account));
    const choice = threadAccountChoiceFor(thread.accountChoice, thread.modelSelection.instanceId);
    const target = await chooseHoldAccount(
      targets,
      accounts.owner,
      compact,
      choice?.account ?? null,
    );
    if (!target) return;
    const result = await runAtomCommand(
      appAtomRegistry,
      serverEnvironment.setThreadAccount,
      {
        environmentId,
        input: {
          threadId,
          account: target.alias,
          reportPinWarning: true,
          reportBackgroundWork: true,
          ...(compact
            ? { compactFirst: true, requireCompaction: true as const }
            : {
                stall:
                  target.alias !== null &&
                  choice !== null &&
                  threadAccountChoiceStalls(choice, Date.now()),
              }),
        },
      },
      { reportFailure: false },
    );
    refresh();
    if (result._tag === "Success") {
      noteHoldAccountChange(threadRef);
      if (compact)
        void showAlert(
          m(msg("Compacting first")),
          m(
            msg`The thread switches to ${{ account: target.title }} on its next turn after the compaction. If the compaction is skipped, it stays on its account.`,
          ),
        );
    }
    return result;
  };

  const toggleSnooze = () =>
    snoozed
      ? runAtomCommand(
          appAtomRegistry,
          threadEnvironment.unsnooze,
          { environmentId, input: { threadId, reason: "user" } },
          { reportFailure: false },
        )
      : runAtomCommand(
          appAtomRegistry,
          threadEnvironment.snooze,
          { environmentId, input: { threadId, snoozedUntil: hold.resetAt } },
          { reportFailure: false },
        );
  const pauseInMore = actions.pause && (actions.compact || actions.switchAccount);
  const more = [
    ...(actions.compact ? [{ title: m(msg("Compact")), run: () => act("compact") }] : []),
    ...(canSet && actions.compactAndSwitch.length
      ? [{ title: m(msg("Compact and switch…")), run: () => switchAccount(true) }]
      : []),
    ...(actions.snooze
      ? [{ title: snoozed ? m(msg("Wake now")) : m(msg("Snooze until reset")), run: toggleSnooze }]
      : []),
    ...(pauseInMore ? [{ title: m(msg("Pause until reset")), run: () => act("pause") }] : []),
  ];
  const showMore = async () => {
    const index = await chooseOption(
      title,
      more.map((item) => ({ title: item.title, selected: false })),
    );
    return more[index]?.run();
  };
  const options = () => navigation.push("ThreadRunNow", threadRef);
  const untilReset = actions.runNow?.kind === "until_reset" || actions.runNow?.untilReset === true;
  const button = (label: string, onPress: () => void, locked = disabled) => (
    <Pressable
      disabled={locked}
      onPress={onPress}
      layout={{ minHeight: 44, justifyContent: "center" }}
    >
      <Text fontSize={14} fontWeight="medium" color={locked ? theme.muted : theme.primary}>
        {label}
      </Text>
    </Pressable>
  );

  return (
    <View
      layout={{ gap: 4, padding: 12, borderWidth: 1 }}
      style={{
        background: theme.screen,
        borderColor: colorWithAlpha(theme.warningForeground, 0.25),
        cornerRadius: 12,
      }}
    >
      <Text
        fontSize={15}
        fontWeight="medium"
        color={hold.released ? theme.foreground : theme.warningForeground}
        numberOfLines={0}
      >
        {title}
      </Text>
      <Text fontSize={13} color={theme.secondary} numberOfLines={0}>
        {description}
      </Text>
      <View layout={{ flexDirection: "row", flexWrap: "wrap", columnGap: 16, marginBottom: -8 }}>
        {hold.released || hold.activeRelease ? (
          button(m(msg("Turn off")), () => void run(() => act("restore")))
        ) : (
          <>
            {untilReset ? button(m(msg("Run now")), () => void run(() => act("release"))) : null}
            {actions.runNow?.kind === "override"
              ? button(untilReset ? m(msg("Run now options")) : m(msg("Run now…")), options)
              : null}
          </>
        )}
        {hold.released ? null : (
          <>
            {actions.switchAccount
              ? button(
                  m(msg("Switch account…")),
                  () => void run(() => switchAccount(false)),
                  disabled || !canSet,
                )
              : null}
            {actions.allowFallback
              ? button(
                  m(msg("Allow fallback until reset")),
                  () => void run(() => act("stop_waiting")),
                )
              : null}
            {actions.pause && !pauseInMore
              ? button(m(msg("Pause until reset")), () => void run(() => act("pause")))
              : null}
            {actions.stopTurn ? button(m(msg("Stop turn")), () => void onStop(activeRunId)) : null}
            {more.length ? button(m(msg("More")), () => void run(showMore)) : null}
          </>
        )}
      </View>
      {!hold.released && actions.allowFallback ? (
        <Text fontSize={12} color={theme.secondary} numberOfLines={0}>
          {m(
            msg(
              "Lets the router use another account until this account resets (for an hour when the reset is unknown), then the thread waits for it again. Switching accounts writes the context to a new cache.",
            ),
          )}
        </Text>
      ) : null}
    </View>
  );
}
