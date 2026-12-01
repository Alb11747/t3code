import { T, useGT } from "gt-react-native";
import { useAtomValue } from "@effect/atom-react";
import { StackActions, useNavigation } from "@react-navigation/native";
import { scopedThreadKey } from "../../lib/scopedEntities";
import { activeKeepWarmHold } from "@t3tools/client-runtime/state/claudeKeepWarm";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES,
  hasHoldAccountAlternative,
  hasHoldAccountChoice,
  type ClaudeKeepWarmAction,
  type ClaudeKeepWarmActionInput,
  type EnvironmentId,
  type ScopedThreadRef,
  type ThreadAccountState,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { AsyncResult } from "effect/reactivity";
import { useState } from "react";
import { Alert, View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { useNowMinuteMs } from "../../lib/clock";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { confirmThreadAccountForSend } from "../../state/thread-account-send-guard";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { useQuietThreadStructure } from "../../state/use-thread-detail";
import type { ExistingThreadSettingsRouteParams } from "./ThreadSettingsSheet";

const formatTime = (iso: string) => DateTime.toDateUtc(DateTime.makeUnsafe(iso)).toLocaleString();

/**
 * Fork: the quota router holds this Claude turn's requests, to keep its prompt cache warm,
 * because the thread's pin waits for its account, or because its account hit a short-session cap.
 */
export function KeepWarmStallCard({
  thread,
  threadRef,
  environmentId,
}: {
  thread: EnvironmentThreadShell;
  threadRef: ScopedThreadRef | null;
  environmentId: EnvironmentId;
}) {
  const gt = useGT();
  const now = useNowMinuteMs();
  const structure = useQuietThreadStructure(threadRef);
  const runAction = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAction, {
    reportFailure: false,
  });
  const permitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const snooze = useAtomCommand(threadEnvironment.snooze, { reportFailure: false });
  const unsnooze = useAtomCommand(threadEnvironment.unsnooze, { reportFailure: false });
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [showMore, setShowMore] = useState(false);
  // Fork: the thread settings sheet holds the account picker a bound conversation needs to move.
  const navigation = useNavigation();
  const accounts = useEnvironmentQuery<ThreadAccountState, unknown>(
    serverEnvironment.threadAccountState({
      environmentId,
      input: { threadId: thread.id, modelSelection: thread.modelSelection },
    }),
  ).data;
  const chooseAccount = () =>
    navigation.dispatch(
      StackActions.push("ThreadSettingsSheet", {
        environmentId,
        threadId: thread.id,
        draftKey: scopedThreadKey(environmentId, thread.id),
      } satisfies ExistingThreadSettingsRouteParams),
    );
  const hold = activeKeepWarmHold(
    structure?.projection.turnItems ?? [],
    thread.runtime?.activeRunId ?? null,
  );
  if (hold === null) return null;
  const snoozed =
    thread.snoozedUntil !== null && Date.parse(thread.snoozedUntil) === Date.parse(hold.resetAt);

  async function run(
    perform: () => Promise<AsyncResult.AsyncResult<unknown, unknown>>,
    failure: string,
  ) {
    setPending(true);
    setError(null);
    const result = await perform();
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(cause instanceof Error ? cause.message : failure);
    }
  }
  const act = async (
    action: ClaudeKeepWarmAction,
    timing?: Pick<ClaudeKeepWarmActionInput, "untilReset">,
  ) => {
    // Compacting continues the thread on whichever account the router places it.
    if (
      action === "compact" &&
      !(await confirmThreadAccountForSend({
        environmentId,
        threadId: thread.id,
        modelSelection: thread.modelSelection,
        routed: accounts !== null,
        kind: "compaction",
      }))
    ) {
      return;
    }
    await run(
      () => runAction({ environmentId, input: { threadId: thread.id, action, ...timing } }),
      gt("Could not change the stalled thread."),
    );
  };
  const toggleSnooze = () =>
    run(
      () =>
        snoozed
          ? unsnooze({ environmentId, input: { threadId: thread.id, reason: "user" } })
          : snooze({ environmentId, input: { threadId: thread.id, snoozedUntil: hold.resetAt } }),
      snoozed ? gt("Could not wake the thread.") : gt("Could not snooze the thread."),
    );
  const disabled = pending || !permitted;
  const runNow = () =>
    Alert.alert(gt("Run now"), gt("Running now can hit the account’s usage limit."), [
      { text: gt("Cancel"), style: "cancel" },
      {
        text: hold.usageHoldOverride
          ? gt("Run for {minutes} minutes", { minutes: DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES })
          : gt("Run now"),
        onPress: () => void act("release"),
      },
      ...(hold.usageHoldOverride && !hold.resetUnknown && Date.parse(hold.resetAt) > now
        ? [{ text: gt("Until reset"), onPress: () => void act("release", { untilReset: true }) }]
        : []),
    ]);
  const limit =
    hold.window === "7d"
      ? hold.account
        ? gt("The weekly limit of {account}", { account: hold.account })
        : gt("The weekly limit")
      : hold.account
        ? gt("The 5-hour limit of {account}", { account: hold.account })
        : gt("The 5-hour limit");
  const failure = error ? (
    <Text accessibilityRole="alert" className="text-sm text-destructive">
      {error}
    </Text>
  ) : null;

  if (hold.released) {
    return (
      <View className="mx-3 mb-2 gap-2 rounded-xl border border-border bg-screen p-3">
        <Text className="text-sm">
          {gt("Usage hold overridden. Requests may run until {time}.", {
            time: formatTime(hold.overrideUntil ?? hold.resetAt),
          })}
        </Text>
        <View className="flex-row flex-wrap gap-2">
          <Button
            label={gt("Restore hold")}
            tone="secondary"
            disabled={disabled}
            onPress={() => void act("restore")}
          />
        </View>
        {failure}
      </View>
    );
  }

  if (hold.kind === "pin" || hold.protectedReserve || hold.reason === "short_cap") {
    const pinned = hold.account ?? gt("the chosen account");
    const capped = hold.reason === "short_cap";
    const canSwitch = hasHoldAccountChoice(accounts, hold.account);
    const canFallback =
      !hold.usageHoldOverride &&
      !accounts?.owner &&
      hold.waitingForAccount &&
      !capped &&
      !hold.protectedReserve &&
      hasHoldAccountAlternative(accounts, hold.account, thread.modelSelection.model, now);
    return (
      <View className="mx-3 mb-2 gap-2 rounded-xl border border-warning-foreground/25 bg-screen p-3">
        <Text className="text-sm text-warning-foreground">
          {hold.protectedReserve
            ? hold.resetUnknown
              ? gt(
                  "The router protects the usage reserve on {account} and checks again at {releaseAt}.",
                  {
                    account: pinned,
                    releaseAt: formatTime(hold.releaseAt),
                  },
                )
              : gt(
                  "The router is protecting the usage reserve on {account}. The usage window resets at {resetAt}. The router checks again at {releaseAt}.",
                  {
                    account: pinned,
                    resetAt: formatTime(hold.resetAt),
                    releaseAt: formatTime(hold.releaseAt),
                  },
                )
            : capped
              ? gt(
                  "{account} reached its short-session cap. The rest of its 5-hour limit, which resets at {resetAt}, is kept for long-running threads. It checks again at {releaseAt}.",
                  {
                    account: hold.account ?? gt("This account"),
                    resetAt: formatTime(hold.resetAt),
                    releaseAt: formatTime(hold.releaseAt),
                  },
                )
              : hold.paced
                ? gt(
                    "{account} is ahead of its usage pace, so this thread waits until it is back on pace at {resetAt}. It checks again at {releaseAt}.",
                    {
                      account: hold.account ?? gt("This account"),
                      resetAt: formatTime(hold.resetAt),
                      releaseAt: formatTime(hold.releaseAt),
                    },
                  )
                : hold.resetUnknown
                  ? gt(
                      "The router cannot use {pinned} right now. It checks again at {releaseAt}.",
                      { pinned, releaseAt: formatTime(hold.releaseAt) },
                    )
                  : hold.waitingForAccount
                    ? gt(
                        "Waiting for {pinned} to reset at {resetAt} (this thread is set to wait for it).",
                        { pinned, resetAt: formatTime(hold.resetAt) },
                      )
                    : gt(
                        "The router is holding requests on {pinned}. The usage window resets at {resetAt}.",
                        { pinned, resetAt: formatTime(hold.resetAt) },
                      )}
        </Text>
        <View className="flex-row flex-wrap gap-2">
          {hold.kind !== "pin" || hold.usageHoldOverride ? (
            <Button label={gt("Run now")} tone="secondary" disabled={disabled} onPress={runNow} />
          ) : null}
          {canSwitch ? (
            <Button
              label={gt("Switch account…")}
              tone="secondary"
              disabled={disabled}
              onPress={chooseAccount}
            />
          ) : null}
          {canFallback ? (
            <Button
              label={gt("Allow fallback")}
              tone="secondary"
              disabled={disabled}
              onPress={() => void act("stop_waiting")}
            />
          ) : null}
          {!canSwitch && !hold.resetUnknown ? (
            <Button
              label={gt("Pause until reset")}
              tone="secondary"
              disabled={disabled}
              onPress={() => void act("pause")}
            />
          ) : null}
          {hold.resetUnknown ? null : showMore ? (
            <>
              <Button
                label={snoozed ? gt("Wake now") : gt("Snooze until reset")}
                tone="secondary"
                disabled={disabled}
                onPress={() => void toggleSnooze()}
              />
              {canSwitch ? (
                <Button
                  label={gt("Pause until reset")}
                  tone="secondary"
                  disabled={disabled}
                  onPress={() => void act("pause")}
                />
              ) : null}
            </>
          ) : (
            <Button label={gt("More")} tone="secondary" onPress={() => setShowMore(true)} />
          )}
        </View>
        {canFallback ? (
          <Text className="text-xs text-foreground-muted">
            <T>
              Temporarily lets the router use another account. Switching accounts writes the context
              to a new cache.
            </T>
          </Text>
        ) : null}
        {failure}
      </View>
    );
  }

  return (
    <View className="mx-3 mb-2 gap-2 rounded-xl border border-warning-foreground/25 bg-screen p-3">
      <Text className="text-sm text-warning-foreground">
        {hold.paced
          ? gt(
              "Stalled to keep Claude's cache warm. {account} is ahead of its usage pace until {resetAt}. The next request runs at {releaseAt}.",
              {
                account: hold.account ?? gt("This account"),
                resetAt: formatTime(hold.resetAt),
                releaseAt: formatTime(hold.releaseAt),
              },
            )
          : gt(
              "Stalled to keep Claude's cache warm. {limit} resets at {resetAt}. The next request runs at {releaseAt}.",
              { limit, resetAt: formatTime(hold.resetAt), releaseAt: formatTime(hold.releaseAt) },
            )}
      </Text>
      <View className="flex-row flex-wrap gap-2">
        <Button label={gt("Run now")} tone="secondary" disabled={disabled} onPress={runNow} />
        <Button
          label={gt("Switch account")}
          tone="secondary"
          disabled={disabled}
          onPress={() => (accounts?.owner ? chooseAccount() : void act("switch"))}
        />
        {showMore ? (
          <>
            {accounts ? (
              <Button label={gt("Choose account…")} tone="secondary" onPress={chooseAccount} />
            ) : null}
            <Button
              label={gt("Compact")}
              tone="secondary"
              disabled={disabled}
              onPress={() => void act("compact")}
            />
            <Button
              label={snoozed ? gt("Wake now") : gt("Snooze until reset")}
              tone="secondary"
              disabled={disabled}
              onPress={() => void toggleSnooze()}
            />
            <Button
              label={gt("Pause until reset")}
              tone="secondary"
              disabled={disabled}
              onPress={() => void act("pause")}
            />
          </>
        ) : (
          <Button label={gt("More")} tone="secondary" onPress={() => setShowMore(true)} />
        )}
      </View>
      <Text className="text-xs text-foreground-muted">
        <T>
          Switching writes the context to the other account's cache once (cold cache write). A
          conversation bound to its account also drops its earlier thinking.
        </T>
      </Text>
      {failure}
    </View>
  );
}
