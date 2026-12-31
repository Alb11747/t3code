import { useAtomValue } from "@effect/atom-react";
import {
  activeKeepWarmHold,
  keepWarmHoldActions,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import {
  initialRunNowDraft,
  runNowAccountUsage,
  runNowDraftProblems,
  runNowOptions,
  type RunNowDraft,
} from "@t3tools/client-runtime/state/runNowOptions";
import {
  atomCommandFailureMessage,
  isAtomCommandInterrupted,
  runAtomCommand,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { deriveThreadStructureRuntime } from "@t3tools/client-runtime/state/thread-execution";
import { formatUpcomingTime } from "@t3tools/client-runtime/state/upcomingTime";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import { isHoldAccount, type ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import { msg } from "gt-i18n";
import { type StackNavigationProp, useNavigation, useRoute } from "nitro-ui-navigation";
import { useState } from "react";

import { useMessages } from "../../i18n/messages.ts";
import type { DetailRoutes } from "../../routes.ts";
import { orchestrationEnvironment } from "../../state/orchestration.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { useEnvironmentScope } from "../../state/server.ts";
import { useDeadlinePassed } from "../../state/threadList.ts";
import { environmentThreadDetails, environmentThreadShells } from "../../state/threads.ts";
import { Button } from "../../ui/Button.tsx";
import { GroupedRow, GroupedSection } from "../../ui/Grouped.tsx";
import { ScrollPage } from "../../ui/ScrollPage.tsx";
import { useTheme } from "../../ui/theme.ts";
import { chooseOption, pickDate } from "../../ui/uikit.ts";
import { ChoiceRow, Note, ToggleRow } from "../settings/controls.tsx";
import { useNowMinuteMs } from "../usage/UsageLimits.tsx";
import { refreshHoldRouting } from "../usage/UsageRouting.fork.tsx";
import { useHoldAccounts } from "./holdAccount.fork.ts";

export function ThreadRunNowSheet() {
  const ref = useRoute().params as DetailRoutes["ThreadRunNow"];
  return <RunNowSheet key={`${ref.environmentId}:${ref.threadId}`} {...ref} />;
}

function RunNowSheet({ change, ...ref }: DetailRoutes["ThreadRunNow"]) {
  const m = useMessages();
  const theme = useTheme();
  const now = useNowMinuteMs();
  const thread = useAtomValue(environmentThreadShells.threadShellAtom(ref));
  const projection = useAtomValue(environmentThreadDetails.quietThreadAtom(ref))?.projection;
  const hold = projection
    ? activeKeepWarmHold(
        projection.turnItems,
        deriveThreadStructureRuntime(projection)?.activeRunId ?? null,
      )
    : null;
  const actions = hold
    ? keepWarmHoldActions({ hold, accounts: undefined, model: null, now })
    : null;
  const waiting =
    hold !== null &&
    (change
      ? actions?.changeRunNow === true
      : !hold.released && !hold.activeRelease && actions?.runNow?.kind === "override");
  // The server optimistically marks the hold released. Keep the draft through a router refusal.
  const [lastHold, setLastHold] = useState(waiting ? hold : null);
  if (waiting && hold !== lastHold) setLastHold(hold);
  const shown = waiting ? hold : lastHold;
  return (
    <ScrollPage
      gap={20}
      paddingTop={16}
      paddingHorizontal={16}
      paddingBottom={24}
      background={theme.sheet}
    >
      {thread && shown ? (
        <RunNowForm thread={thread} hold={shown} now={now} waiting={waiting} changing={change} />
      ) : (
        <Note>
          {change
            ? m(msg("Run now can no longer be changed for this thread."))
            : m(msg("This thread is not waiting for quota anymore."))}
        </Note>
      )}
    </ScrollPage>
  );
}

const percentages = Array.from({ length: 20 }, (_, i) => (i + 1) * 5);

function RunNowForm({
  thread,
  hold,
  now,
  waiting,
  changing,
}: {
  readonly thread: EnvironmentThreadShell;
  readonly hold: ClaudeKeepWarmHold;
  readonly now: number;
  readonly waiting: boolean;
  readonly changing: boolean;
}) {
  const m = useMessages();
  const navigation = useNavigation<StackNavigationProp<DetailRoutes>>();
  const { environmentId } = thread;
  const accounts = useHoldAccounts(thread);
  const permitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const resetPassed = useDeadlinePassed(Date.parse(hold.resetAt));
  const resetKnown = !changing && !hold.resetUnknown && !resetPassed;
  const [edited, setDraft] = useState<RunNowDraft>(() =>
    initialRunNowDraft(resetKnown, Date.now(), changing ? hold : undefined),
  );
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const draft: RunNowDraft =
    edited.until === "reset" && !resetKnown ? { ...edited, until: "hour" } : edited;
  const change = (next: Partial<RunNowDraft>) => setDraft({ ...draft, ...next });
  const account = accounts?.accounts.find((candidate) => isHoldAccount(candidate, hold.account));
  const usage = runNowAccountUsage(account);
  const usedNow = [
    usage.session === undefined ? null : m(msg`5-hour ${{ percent: Math.round(usage.session) }}%`),
    usage.weekly === undefined ? null : m(msg`weekly ${{ percent: Math.round(usage.weekly) }}%`),
  ].filter((part) => part !== null);
  const { badTime, alreadyAbove } = runNowDraftProblems(draft, account, now);
  const endPassed = useDeadlinePassed(draft.until === "time" ? draft.endsAt : null);
  const invalidTime = badTime || endPassed;
  const disabled = !permitted || !canOperate || pending || !waiting;
  const blocked = disabled || invalidTime || alreadyAbove;
  const at = (ms: number) => formatUpcomingTime(new Date(ms).toISOString(), now, m);

  const chooseTime = async () => {
    const selected = await pickDate({
      title: m(msg("Run now until")),
      confirmText: m(msg("Done")),
      initial: new Date(draft.endsAt),
      minimum: new Date(),
    });
    if (selected) change({ until: "time", endsAt: Date.parse(selected) });
  };
  const chooseLimit = async () => {
    const index = await chooseOption(
      m(msg("Stop at")),
      percentages.map((percent) => ({ title: `${percent}%`, selected: percent === draft.percent })),
    );
    const percent = percentages[index];
    if (percent !== undefined) change({ percent });
  };
  const submit = async (submitted: number) => {
    if (blocked) return;
    if (
      runNowDraftProblems(draft, account, submitted).badTime ||
      (draft.until === "reset" && submitted >= Date.parse(hold.resetAt))
    )
      return;
    setPending(true);
    setError(null);
    const result = await runAtomCommand(
      appAtomRegistry,
      orchestrationEnvironment.claudeKeepWarmAction,
      {
        environmentId,
        input: { threadId: thread.id, action: "release", ...runNowOptions(draft, submitted) },
      },
      { reportFailure: false },
    );
    setPending(false);
    if (result._tag === "Success") {
      refreshHoldRouting(environmentId);
      if (navigation.isFocused()) navigation.goBack();
    } else if (!isAtomCommandInterrupted(result)) setError(atomCommandFailureMessage(result, m));
  };

  const unavailable = changing
    ? m(msg("Run now can no longer be changed for this thread."))
    : m(msg("This thread is not waiting for quota anymore."));
  if (!waiting && !pending && !error) return <Note>{unavailable}</Note>;
  return (
    <>
      {error ? <Note tone="danger">{error}</Note> : null}
      {!waiting && !pending ? <Note>{unavailable}</Note> : null}
      <GroupedSection
        title={m(msg("Run now until"))}
        problem={invalidTime ? m(msg("Choose a time in the next 7 days.")) : undefined}
        footer={m(msg("If the account runs out, the thread can move to another account."))}
        separated
      >
        {resetKnown ? (
          <ChoiceRow
            title={hold.window === "7d" ? m(msg("The weekly reset")) : m(msg("The 5-hour reset"))}
            description={formatUpcomingTime(hold.resetAt, now, m)}
            selected={draft.until === "reset"}
            disabled={disabled}
            onPress={() => change({ until: "reset" })}
          />
        ) : null}
        <ChoiceRow
          title={m(msg("One hour from now"))}
          description={at(now + 3_600_000)}
          selected={draft.until === "hour"}
          disabled={disabled}
          onPress={() => change({ until: "hour" })}
        />
        <ChoiceRow
          title={m(msg("A time you choose"))}
          {...(draft.until === "time" ? { description: at(draft.endsAt) } : {})}
          selected={draft.until === "time"}
          disabled={disabled}
          onPress={() => void chooseTime()}
        />
        <ChoiceRow
          title={m(msg("You turn it off"))}
          selected={draft.until === "forever"}
          disabled={disabled}
          onPress={() => change({ until: "forever" })}
        />
      </GroupedSection>
      <GroupedSection
        problem={
          alreadyAbove
            ? m(
                msg`The account is already at ${{ percent: Math.round(usage.used) }}%, so nothing would run.`,
              )
            : undefined
        }
        footer={
          draft.percent >= 100
            ? m(msg("100% is the account's own limit."))
            : draft.scope === "overall"
              ? m(msg("Counts what all Claude accounts have used."))
              : usedNow.length === 0
                ? m(msg("Counts both the 5-hour and weekly limit."))
                : m(msg`Used now: ${{ usage: usedNow.join(" · ") }}`)
        }
        separated
      >
        <GroupedRow
          title={m(msg("Stop at"))}
          detail={`${draft.percent}%`}
          disabled={disabled}
          onPress={() => void chooseLimit()}
          chevron
        />
        {draft.percent < 100 && (draft.scope === "overall" || (accounts?.accounts.length ?? 0) > 1)
          ? (["account", "overall"] as const).map((scope) => (
              <ChoiceRow
                key={scope}
                title={scope === "account" ? m(msg("This account")) : m(msg("All accounts"))}
                selected={draft.scope === scope}
                disabled={disabled}
                onPress={() => change({ scope })}
              />
            ))
          : null}
      </GroupedSection>
      <GroupedSection>
        <ToggleRow
          title={m(msg("Priority threads go first"))}
          description={m(msg("Still waits when one needs this account."))}
          value={draft.priorityFirst}
          disabled={disabled}
          onChange={(priorityFirst) => change({ priorityFirst })}
        />
      </GroupedSection>
      <Button
        fullWidth
        tone="primary"
        disabled={blocked}
        label={changing ? m(msg("Save")) : m(msg("Run now"))}
        onPress={() => void submit(Date.now())}
      />
      <Button
        fullWidth
        tone="text"
        disabled={pending}
        label={m(msg("Cancel"))}
        onPress={() => navigation.goBack()}
      />
    </>
  );
}
