import { T, useGT, useMessages } from "gt-react-native";
import { useAtomValue } from "@effect/atom-react";
import { StackActions, useNavigation } from "@react-navigation/native";
import { scopedThreadKey } from "../../lib/scopedEntities";
import {
  activeKeepWarmHold,
  heldRunIsCompaction,
  keepWarmHoldActions,
  keepWarmHoldCopy,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import { threadContextTokens } from "@t3tools/client-runtime/state/context-window";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { deriveThreadStructureRuntime } from "@t3tools/client-runtime/state/thread-execution";
import {
  DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES,
  type ClaudeKeepWarmAction,
  type ClaudeKeepWarmActionInput,
  type EnvironmentId,
  type ScopedThreadRef,
  type RouterAccountAlias,
  type ThreadAccountState,
} from "@t3tools/contracts";
import { AsyncResult } from "effect/reactivity";
import { useState } from "react";
import { Alert, View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { useNowMinuteMs } from "../../lib/clock";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { confirmThreadAccountForSend } from "../../state/thread-account-send-guard.fork";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { useQuietThreadStructure } from "../../state/use-thread-detail";
import { formatUpcomingTime } from "../../lib/upcomingTime.fork";
import type { ExistingThreadSettingsRouteParams } from "./ThreadSettingsSheet";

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
  const messages = useMessages();
  const now = useNowMinuteMs();
  const projection = useQuietThreadStructure(threadRef)?.projection;
  const runAction = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAction, {
    reportFailure: false,
  });
  const permitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const snooze = useAtomCommand(threadEnvironment.snooze, { reportFailure: false });
  const unsnooze = useAtomCommand(threadEnvironment.unsnooze, { reportFailure: false });
  const interruptTurn = useAtomCommand(threadEnvironment.interruptTurn, { reportFailure: false });
  const setAccount = useAtomCommand(serverEnvironment.setThreadAccount, { reportFailure: false });
  const canSetAccount = useAtomValue(
    serverEnvironment.setThreadAccount.permissionAtom(environmentId),
  );
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [showMore, setShowMore] = useState(false);
  const [choosingCompactTarget, setChoosingCompactTarget] = useState(false);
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
  const runtime = projection === undefined ? null : deriveThreadStructureRuntime(projection);
  const hold = activeKeepWarmHold(projection?.turnItems ?? [], runtime?.activeRunId ?? null);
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
    } else if (AsyncResult.isSuccess(result) && result.value === "pin-may-linger") {
      setError(
        gt`The thread’s choice was updated. The previous account pin may still be active on the router.`,
      );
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
      () =>
        runAction({
          environmentId,
          input: { threadId: thread.id, action, ...timing, reportPinWarning: true },
        }),
      gt`Could not change the stalled thread.`,
    );
  };
  const toggleSnooze = () =>
    run(
      () =>
        snoozed
          ? unsnooze({ environmentId, input: { threadId: thread.id, reason: "user" } })
          : snooze({ environmentId, input: { threadId: thread.id, snoozedUntil: hold.resetAt } }),
      snoozed ? gt`Could not wake the thread.` : gt`Could not snooze the thread.`,
    );
  const compactAndSwitch = async (alias: RouterAccountAlias, account: string) => {
    setPending(true);
    setError(null);
    const result = await setAccount({
      environmentId,
      input: { threadId: thread.id, account: alias, compactFirst: true, requireCompaction: true },
    });
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(cause instanceof Error ? cause.message : gt`Could not switch accounts`);
      return;
    }
    setChoosingCompactTarget(false);
    // An alert, since the card goes away once the held turn stops.
    Alert.alert(
      gt`Compacting first`,
      gt`The thread switches to ${{ account }} on its next turn after the compaction. If the compaction is skipped, it stays on its account.`,
    );
  };
  const stopTurn = () =>
    run(
      () => interruptTurn({ environmentId, input: { threadId: thread.id } }),
      gt`Failed to interrupt the current turn.`,
    );
  const disabled = pending || !permitted;
  const { title, description } = keepWarmHoldCopy(
    hold,
    (iso) => formatUpcomingTime(iso, now, messages),
    messages,
  );
  const failure = error ? (
    <Text accessibilityRole="alert" className="text-sm text-destructive">
      {error}
    </Text>
  ) : null;

  if (hold.released) {
    return (
      <View className="mx-3 mb-2 gap-2 rounded-xl border border-border bg-screen p-3">
        <View className="gap-0.5">
          <Text className="text-sm font-t3-medium">{title}</Text>
          <Text className="text-xs text-foreground-muted">{description}</Text>
        </View>
        <View className="flex-row flex-wrap gap-2">
          <Button
            label={gt`Restore hold`}
            tone="secondary"
            disabled={disabled}
            onPress={() => void act("restore")}
          />
        </View>
        {failure}
      </View>
    );
  }

  const actions = keepWarmHoldActions({
    hold,
    accounts,
    model: thread.modelSelection.model,
    now,
    contextTokens: projection ? threadContextTokens(projection) : null,
    heldCompaction:
      projection !== undefined && heldRunIsCompaction(projection, runtime?.activeRunId ?? null),
  });
  const compactTargets = canSetAccount ? actions.compactAndSwitch : [];
  const pinLike = hold.kind === "pin" || hold.protectedReserve || hold.reason === "short_cap";
  // A pin hold keeps Pause on the card unless an account switch takes the spot.
  const pauseInMore = actions.pause && (!pinLike || actions.switchAccount !== null);
  const hasMore =
    actions.snooze ||
    pauseInMore ||
    actions.compact ||
    actions.chooseAccount ||
    compactTargets.length > 0;
  const runNow = () => {
    const runNowOption = actions.runNow;
    if (runNowOption === null) return;
    Alert.alert(
      runNowOption.kind === "override" ? gt`Run now` : gt`Run until reset`,
      gt`Running now can hit the account’s usage limit.`,
      [
        { text: gt`Cancel`, style: "cancel" },
        {
          text:
            runNowOption.kind === "override"
              ? gt`Run for ${{ minutes: DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES }} minutes`
              : gt`Run until reset`,
          onPress: () => void act("release"),
        },
        ...(runNowOption.kind === "override" && runNowOption.untilReset
          ? [{ text: gt`Until reset`, onPress: () => void act("release", { untilReset: true }) }]
          : []),
      ],
    );
  };

  return (
    <View className="mx-3 mb-2 gap-2 rounded-xl border border-warning-foreground/25 bg-screen p-3">
      <View className="gap-0.5">
        <Text className="text-sm font-t3-medium text-warning-foreground">{title}</Text>
        <Text className="text-xs text-foreground-muted">{description}</Text>
      </View>
      <View className="flex-row flex-wrap gap-2">
        {actions.runNow === null ? null : (
          <Button
            label={actions.runNow.kind === "override" ? gt`Run now` : gt`Run until reset`}
            tone="secondary"
            disabled={disabled}
            onPress={runNow}
          />
        )}
        {actions.switchAccount === null ? null : (
          <Button
            label={actions.switchAccount === "picker" ? gt`Switch account…` : gt`Switch account`}
            tone="secondary"
            disabled={disabled}
            onPress={() =>
              actions.switchAccount === "picker" ? chooseAccount() : void act("switch")
            }
          />
        )}
        {actions.allowFallback ? (
          <Button
            label={gt`Allow fallback until reset`}
            tone="secondary"
            disabled={disabled}
            // `stop_waiting` is the name older servers accept.
            onPress={() => void act("stop_waiting")}
          />
        ) : null}
        {actions.pause && !pauseInMore ? (
          <Button
            label={gt`Pause until reset`}
            tone="secondary"
            disabled={disabled}
            onPress={() => void act("pause")}
          />
        ) : null}
        {actions.stopTurn ? (
          <Button
            label={gt`Stop turn`}
            tone="secondary"
            disabled={disabled}
            onPress={() => void stopTurn()}
          />
        ) : null}
        {!hasMore ? null : showMore ? (
          <>
            {actions.chooseAccount ? (
              <Button label={gt`Choose account…`} tone="secondary" onPress={chooseAccount} />
            ) : null}
            {actions.compact ? (
              <Button
                label={gt`Compact`}
                tone="secondary"
                disabled={disabled}
                onPress={() => void act("compact")}
              />
            ) : null}
            {compactTargets.length > 0 && !choosingCompactTarget ? (
              <Button
                label={gt`Compact and switch…`}
                tone="secondary"
                disabled={disabled}
                onPress={() => setChoosingCompactTarget(true)}
              />
            ) : null}
            {actions.snooze ? (
              <Button
                label={snoozed ? gt`Wake now` : gt`Snooze until reset`}
                tone="secondary"
                disabled={disabled}
                onPress={() => void toggleSnooze()}
              />
            ) : null}
            {pauseInMore ? (
              <Button
                label={gt`Pause until reset`}
                tone="secondary"
                disabled={disabled}
                onPress={() => void act("pause")}
              />
            ) : null}
          </>
        ) : (
          <Button label={gt`More`} tone="secondary" onPress={() => setShowMore(true)} />
        )}
      </View>
      {choosingCompactTarget && compactTargets.length > 0 ? (
        <View className="gap-2">
          <Text className="text-xs text-foreground-muted">
            {gt`Compacts on the warm account, so the new one writes only the summary.`}
          </Text>
          <View className="flex-row flex-wrap gap-2">
            {compactTargets.map(({ id, email, routerAlias }) =>
              routerAlias === undefined ? null : (
                <Button
                  key={id}
                  label={email ?? routerAlias}
                  tone="secondary"
                  disabled={disabled}
                  onPress={() => void compactAndSwitch(routerAlias, email ?? routerAlias)}
                />
              ),
            )}
            <Button
              label={gt`Cancel`}
              tone="text"
              onPress={() => setChoosingCompactTarget(false)}
            />
          </View>
        </View>
      ) : null}
      {actions.allowFallback ? (
        <Text className="text-xs text-foreground-muted">
          <T>
            Lets the router use another account until this account resets (for an hour when the
            reset is unknown), then the thread waits for it again. Switching accounts writes the
            context to a new cache.
          </T>
        </Text>
      ) : actions.switchAccount === "router" ? (
        <Text className="text-xs text-foreground-muted">
          <T>
            Switching writes the context to the other account's cache once (cold cache write). A
            conversation bound to its account also drops its earlier thinking.
          </T>
        </Text>
      ) : null}
      {failure}
    </View>
  );
}
