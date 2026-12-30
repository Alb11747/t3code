import { useAtomValue } from "@effect/atom-react";
import { DateTimePicker } from "@expo/ui/community/datetime-picker";
import { useNavigation, type StaticScreenProps } from "@react-navigation/native";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import {
  activeKeepWarmHold,
  keepWarmHoldActions,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import {
  initialRunNowDraft,
  MAX_RELEASE_MS,
  runNowAccountUsage,
  runNowDraftProblems,
  runNowOptions,
  type RunNowDraft,
} from "@t3tools/client-runtime/state/runNowOptions";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { deriveThreadStructureRuntime } from "@t3tools/client-runtime/state/thread-execution";
import { formatUpcomingTime } from "@t3tools/client-runtime/state/upcomingTime";
import { isHoldAccount, type ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { ThreadAccountState } from "@t3tools/contracts/threadAccount.fork";
import { T, useGT, useMessages } from "gt-react-native";
import { useState } from "react";
import { Platform, ScrollView, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { AppText as Text } from "../../components/ui/AppText";
import { ListActionRow } from "../../components/ui/ListActionRow";
import { ListChoiceRow } from "../../components/ui/ListChoiceRow";
import { ListSection } from "../../components/ui/ListSection";
import { ListToggleRow } from "../../components/ui/ListToggleRow";
import { ScreenContent } from "../../components/ui/ScreenContent";
import { SheetHeader } from "../../components/ui/SheetHeader";
import { SliderRow } from "../../components/ui/SliderRow";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { useNowMinuteMs } from "../../lib/clock";
import { scopedThreadKey } from "../../lib/scopedEntities";
import { useThreadShell } from "../../state/entities";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { useQuietThreadStructure } from "../../state/use-thread-detail";

export type ThreadRunNowParams = ScopedThreadRef & { readonly change: boolean };

/** Fork: Run now with another end, a usage limit, or priority threads first, as on web. */
export function ThreadRunNowSheet({ route }: StaticScreenProps<ThreadRunNowParams>) {
  const { environmentId, threadId } = route.params;
  // The last hold and the draft belong to one thread.
  return <ThreadRunNow key={scopedThreadKey(environmentId, threadId)} {...route.params} />;
}

function ThreadRunNow({ change, ...ref }: ThreadRunNowParams) {
  const gt = useGT();
  const navigation = useNavigation();
  const now = useNowMinuteMs();
  const thread = useThreadShell(ref);
  const projection = useQuietThreadStructure(ref)?.projection;
  const runtime = projection === undefined ? null : deriveThreadStructureRuntime(projection);
  const hold = activeKeepWarmHold(projection?.turnItems ?? [], runtime?.activeRunId ?? null);
  const actions =
    hold === null ? null : keepWarmHoldActions({ hold, accounts: undefined, model: null, now });
  const available =
    hold !== null &&
    (change
      ? actions?.changeRunNow === true
      : !hold.released && !hold.activeRelease && actions?.runNow?.kind === "override");
  // The server marks a hold released before the router answers, and takes it back on a refusal.
  // The form stays on the last hold meanwhile, so it keeps its choices and can show the refusal.
  const [lastHold, setLastHold] = useState(available ? hold : null);
  if (available && hold !== lastHold) setLastHold(hold);
  const shownHold = available ? hold : lastHold;
  if (thread === null || shownHold === null) {
    return (
      <View collapsable={false} className="flex-1 bg-sheet">
        <SheetHeader title={gt`Run now options`} onClose={() => navigation.goBack()} />
        <ScreenContent>
          <View className="px-5 pt-4">
            <Unavailable changing={change} />
          </View>
        </ScreenContent>
      </View>
    );
  }
  return (
    <RunNowForm
      thread={thread}
      hold={shownHold}
      available={available}
      changing={change}
      resetKnown={!change && shownHold.resetUnknown !== true && Date.parse(shownHold.resetAt) > now}
      now={now}
    />
  );
}

function Unavailable({ changing }: { readonly changing: boolean }) {
  return (
    <Text className="text-sm text-foreground-muted">
      {changing ? (
        <T>Run now can no longer be changed for this thread.</T>
      ) : (
        <T>This thread is not waiting for quota anymore.</T>
      )}
    </Text>
  );
}

function RunNowForm({
  thread,
  hold,
  available,
  changing,
  resetKnown,
  now,
}: {
  readonly thread: EnvironmentThreadShell;
  readonly hold: ClaudeKeepWarmHold;
  readonly available: boolean;
  readonly changing: boolean;
  readonly resetKnown: boolean;
  readonly now: number;
}) {
  const gt = useGT();
  const m = useMessages();
  const locale = useFormattingLocale();
  const navigation = useNavigation();
  const insets = useSafeAreaInsets();
  const { environmentId } = thread;
  const accounts = useEnvironmentQuery<ThreadAccountState, unknown>(
    serverEnvironment.threadAccountState({
      environmentId,
      input: { threadId: thread.id, modelSelection: thread.modelSelection },
    }),
  ).data;
  const runAction = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAction, {
    reportFailure: false,
  });
  const permitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const [edited, setDraft] = useState<RunNowDraft>(() =>
    initialRunNowDraft(resetKnown, Date.now(), changing ? hold : undefined),
  );
  const [picker, setPicker] = useState<{
    readonly field: "date" | "time";
    readonly openedAt: number;
  } | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // The reset can pass while the sheet is open, which takes its choice away.
  const draft: RunNowDraft =
    edited.until === "reset" && !resetKnown ? { ...edited, until: "hour" } : edited;
  const change = (next: Partial<RunNowDraft>) => setDraft({ ...draft, ...next });
  const account = accounts?.accounts.find((candidate) => isHoldAccount(candidate, hold.account));
  const usage = runNowAccountUsage(account);
  const { badTime, alreadyAbove } = runNowDraftProblems(draft, account, now);
  const at = (ms: number) => formatUpcomingTime(new Date(ms).toISOString(), now, m);
  const endsAt = new Date(draft.endsAt);
  const usedNow = [
    usage.session === undefined ? null : gt`5-hour ${{ percent: Math.round(usage.session) }}%`,
    usage.weekly === undefined ? null : gt`weekly ${{ percent: Math.round(usage.weekly) }}%`,
  ].filter((part) => part !== null);

  const submit = async () => {
    setPending(true);
    setError(null);
    const result = await runAction({
      environmentId,
      input: { threadId: thread.id, action: "release", ...runNowOptions(draft, now) },
    });
    setPending(false);
    if (result._tag !== "Failure") {
      // A swipe can close the sheet first; going back then would leave the thread.
      if (navigation.isFocused()) navigation.goBack();
      return;
    }
    if (isAtomCommandInterrupted(result)) return;
    setError(
      errorDisplayMessage(squashAtomCommandFailure(result), m) ??
        gt`Could not change the stalled thread.`,
    );
  };

  return (
    <View collapsable={false} className="flex-1 bg-sheet">
      <SheetHeader
        title={gt`Run now options`}
        onCancel={() => navigation.goBack()}
        dismissDisabled={pending}
        confirm={{
          label: changing ? gt`Save` : gt`Run now`,
          disabled: !permitted || !available || badTime || alreadyAbove,
          loading: pending,
          onPress: () => void submit(),
        }}
      />
      <ScreenContent>
        {available || pending || error !== null ? (
          <ScrollView
            className="flex-1"
            nestedScrollEnabled
            contentInsetAdjustmentBehavior="automatic"
            contentContainerClassName="gap-6 px-4 pt-4"
            contentContainerStyle={{ paddingBottom: Math.max(insets.bottom, 16) + 16 }}
          >
            {error === null ? null : (
              <Text accessibilityRole="alert" className="text-sm text-danger-foreground">
                {error}
              </Text>
            )}
            {available || pending ? null : <Unavailable changing={changing} />}
            <ListSection
              title={gt`Run now until`}
              problem={badTime ? gt`Choose a time in the next 7 days.` : undefined}
              footer={gt`If the account runs out, the thread can move to another account.`}
              separated
            >
              {resetKnown ? (
                <ListChoiceRow
                  label={hold.window === "7d" ? gt`The weekly reset` : gt`The 5-hour reset`}
                  description={formatUpcomingTime(hold.resetAt, now, m)}
                  selected={draft.until === "reset"}
                  disabled={pending}
                  onPress={() => change({ until: "reset" })}
                />
              ) : null}
              <ListChoiceRow
                label={gt`One hour from now`}
                description={at(now + 60 * 60_000)}
                selected={draft.until === "hour"}
                disabled={pending}
                onPress={() => change({ until: "hour" })}
              />
              <ListChoiceRow
                label={gt`A time you choose`}
                selected={draft.until === "time"}
                disabled={pending}
                onPress={() => change({ until: "time" })}
              />
              {draft.until === "time"
                ? (["date", "time"] as const).map((field) => (
                    <View key={field}>
                      <ListActionRow
                        label={field === "date" ? gt`Date` : gt({ context: "time of day" })`Time`}
                        description={
                          field === "date"
                            ? endsAt.toLocaleDateString(locale, { dateStyle: "medium" })
                            : endsAt.toLocaleTimeString(locale, { timeStyle: "short" })
                        }
                        disabled={pending}
                        onPress={() =>
                          setPicker((open) =>
                            open?.field === field ? null : { field, openedAt: Date.now() },
                          )
                        }
                      />
                      {picker?.field === field ? (
                        <DateTimePicker
                          value={endsAt}
                          mode={field}
                          display={Platform.OS === "ios" ? "spinner" : "default"}
                          {...(field === "date"
                            ? {
                                // Android's dialog drops the picked day when these change.
                                minimumDate: new Date(picker.openedAt),
                                maximumDate: new Date(picker.openedAt + MAX_RELEASE_MS),
                              }
                            : {})}
                          onDismiss={() => setPicker(null)}
                          onValueChange={(_, selected) => {
                            // Android shows a dialog that closes on pick; iOS stays inline.
                            if (Platform.OS === "android") setPicker(null);
                            change({ endsAt: selected.getTime() });
                          }}
                        />
                      ) : null}
                    </View>
                  ))
                : null}
              <ListChoiceRow
                label={gt`You turn it off`}
                selected={draft.until === "forever"}
                disabled={pending}
                onPress={() => change({ until: "forever" })}
              />
            </ListSection>
            <ListSection
              problem={
                alreadyAbove
                  ? gt`The account is already at ${{ percent: Math.round(usage.used) }}%, so nothing would run.`
                  : undefined
              }
              footer={
                draft.percent >= 100
                  ? gt`100% is the account's own limit.`
                  : draft.scope === "overall"
                    ? gt`Counts what all Claude accounts have used.`
                    : usedNow.length === 0
                      ? gt`Counts both the 5-hour and weekly limit.`
                      : gt`Used now: ${{ usage: usedNow.join(" · ") }}`
              }
              separated
            >
              <SliderRow
                icon="chart.bar.xaxis"
                label={gt`Stop at`}
                valueLabel={`${draft.percent}%`}
                min={5}
                max={100}
                step={5}
                value={draft.percent}
                disabled={pending}
                onChange={(percent) => change({ percent })}
              />
              {draft.percent < 100 &&
              (draft.scope === "overall" ||
                (changing && hold.scope === "overall") ||
                (accounts?.accounts.length ?? 0) > 1)
                ? (["account", "overall"] as const).map((scope) => (
                    <ListChoiceRow
                      key={scope}
                      label={scope === "account" ? gt`This account` : gt`All accounts`}
                      selected={draft.scope === scope}
                      disabled={pending}
                      onPress={() => change({ scope })}
                    />
                  ))
                : null}
            </ListSection>
            <ListSection>
              <ListToggleRow
                label={gt`Priority threads go first`}
                description={gt`Still waits when one needs this account.`}
                value={draft.priorityFirst}
                disabled={pending}
                onValueChange={(priorityFirst) => change({ priorityFirst })}
              />
            </ListSection>
          </ScrollView>
        ) : (
          <View className="px-5 pt-4">
            <Unavailable changing={changing} />
          </View>
        )}
      </ScreenContent>
    </View>
  );
}
