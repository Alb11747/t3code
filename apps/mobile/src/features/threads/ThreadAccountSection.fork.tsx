import { msg, T, useGT, useLocale, useMessages } from "gt-react-native";
import { useAtomValue } from "@effect/atom-react";
import { accountChangeWaitCopy } from "@t3tools/client-runtime/state/claudeKeepWarm";
import { threadContextTokens } from "@t3tools/client-runtime/state/context-window";
import type { ThreadStructure } from "@t3tools/client-runtime/state/models";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import {
  accountMoveNeedsConfirm,
  accountMovePolicy,
  previewAccount,
} from "@t3tools/client-runtime/thread-account-guard";
import { formatUpcomingTime } from "@t3tools/client-runtime/state/upcomingTime";
import { accountShortLabel } from "@t3tools/shared/hubAccountLabel";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  RouterAccountAlias,
  UsageLimitSourceAccount,
} from "@t3tools/contracts/providerUsageLimits";
import {
  type ThreadAccountChoice,
  type ThreadAccountPreview,
  type ThreadAccountState,
  threadAccountChoiceFor,
  threadAccountChoiceResumesAt,
} from "@t3tools/contracts/threadAccount.fork";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useState } from "react";
import { Pressable, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import * as Dialog from "../../components/ui/Dialog";
import { ThemedSwitch } from "../../components/ui/ThemedSwitch";
import type { MessageResolver } from "../../i18n/messages";
import { cn } from "../../lib/cn";
import { useDeadlinePassed, useNowMinuteMs } from "../../lib/clock";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { noteThreadAccountChange } from "../../state/thread-account-send-guard.fork";
import { useAtomCommand } from "../../state/use-atom-command";

const PROVIDER_NAMES: Record<string, string> = { claudeAgent: "Claude", codex: "Codex" };

const label = (account: UsageLimitSourceAccount) =>
  account.email ?? account.routerAlias ?? account.id;

function leftPercent(account: UsageLimitSourceAccount, kind: "session" | "weekly") {
  const window = account.usageLimits.windows.find((candidate) => candidate.kind === kind);
  return window ? Math.max(0, Math.round(100 - window.usedPercent)) : null;
}

function describe(account: UsageLimitSourceAccount, locale: string, resolve: MessageResolver) {
  const session = leftPercent(account, "session");
  const weekly = leftPercent(account, "weekly");
  return [
    account.plan,
    session === null ? undefined : resolve(msg`5-hour limit: ${{ left: session }}% left`),
    weekly === null ? undefined : resolve(msg`Weekly limit: ${{ left: weekly }}% left`),
    account.subscriptionEndsAt
      ? resolve(
          msg`Plan ends ${{ date: new Date(account.subscriptionEndsAt).toLocaleDateString(locale) }}`,
        )
      : undefined,
  ]
    .filter(Boolean)
    .join(" · ");
}

/**
 * Fork: which CLI Proxy account the thread's requests go to, in the thread settings sheet. Shows
 * only when the provider routes through one quota-router hub with two or more accounts. A draft
 * (`threadId: null`) keeps its choice through `onDraftChange` until its first message sends.
 */
export function ThreadAccountSection(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId | null;
  readonly modelSelection: ModelSelection;
  readonly choice: ThreadAccountChoice | null;
  readonly projection?: ThreadStructure | undefined;
  readonly onDraftChange?: (choice: ThreadAccountChoice | null) => void;
}) {
  const { threadId, onDraftChange } = props;
  const gt = useGT();
  const locale = useLocale();
  const messages = useMessages();
  const query = useEnvironmentQuery<ThreadAccountState, unknown>(
    serverEnvironment.threadAccountState({
      environmentId: props.environmentId,
      input: { ...(threadId ? { threadId } : {}), modelSelection: props.modelSelection },
    }),
  );
  const previewFor = (kind: "next" | "compaction") =>
    serverEnvironment.threadAccountPreview({
      environmentId: props.environmentId,
      input: { ...(threadId ? { threadId } : {}), modelSelection: props.modelSelection, kind },
    });
  // Only a provider with a hub of two or more accounts has a pick to preview.
  const routed = (query.data?.accounts.length ?? 0) >= 2;
  const nextPreview = useEnvironmentQuery<ThreadAccountPreview, unknown>(
    routed ? previewFor("next") : null,
  );
  const compactionPreview = useEnvironmentQuery<ThreadAccountPreview, unknown>(
    routed ? previewFor("compaction") : null,
  );
  const runSet = useAtomCommand(serverEnvironment.setThreadAccount, { reportFailure: false });
  const permitted = useAtomValue(
    serverEnvironment.setThreadAccount.permissionAtom(props.environmentId),
  );
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const state = query.data;
  // Stopping the wait on a held thread lasts until the hold's reset.
  const resumesAt = threadAccountChoiceResumesAt(props.choice);
  const stallResumed = useDeadlinePassed(resumesAt);
  const now = useNowMinuteMs();
  const choice = threadAccountChoiceFor(props.choice, props.modelSelection.instanceId);
  if (!state || (state.accounts.length < 2 && (threadId === null || choice === null))) return null;

  const byAlias = (alias: string | null | undefined) =>
    alias ? state.accounts.find((account) => account.routerAlias === alias) : undefined;
  const chosen = byAlias(choice?.account);
  const driver = state.accounts[0]?.driver;
  const provider = PROVIDER_NAMES[driver ?? ""] ?? gt`Provider`;
  const canWaitForAccount = driver === "claudeAgent";
  const disabled = pending || (threadId !== null && !permitted);

  async function run(
    perform: () => Promise<AsyncResult.AsyncResult<unknown, unknown>>,
    target: UsageLimitSourceAccount | undefined,
  ) {
    setPending(true);
    setError(null);
    const result = await perform();
    setPending(false);
    if (threadId !== null && AsyncResult.isSuccess(result))
      noteThreadAccountChange(props.environmentId, threadId);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(cause instanceof Error ? cause.message : gt`Could not change the account.`);
    } else if (AsyncResult.isSuccess(result) && result.value === "pin-may-linger") {
      setError(
        gt`The thread’s choice was updated. The previous account pin may still be active on the router.`,
      );
    } else if (AsyncResult.isSuccess(result) && result.value === "pending" && target) {
      Dialog.alert(
        gt`Compacting first`,
        gt`The thread switches to ${{ account: label(target) }} on its next turn after the compaction. If the compaction is skipped, it stays on its account.`,
      );
    } else if (AsyncResult.isSuccess(result)) {
      const waits = accountChangeWaitCopy(result.value, messages);
      if (waits !== null) Dialog.alert(waits.title, waits.description);
    }
    query.refresh();
    nextPreview.refresh();
    compactionPreview.refresh();
  }
  const set = (account: RouterAccountAlias | null, waitWhenOut: boolean, compactFirst = false) => {
    const stall = canWaitForAccount && waitWhenOut;
    if (threadId === null) {
      onDraftChange?.(
        account === null
          ? null
          : { sourceId: state.sourceId, account, stall, instanceId: state.instanceId },
      );
      return;
    }
    void run(
      () =>
        runSet({
          environmentId: props.environmentId,
          input: {
            threadId,
            account,
            stall,
            reportPinWarning: true,
            reportBackgroundWork: true,
            ...(compactFirst ? { compactFirst, requireCompaction: true } : {}),
          },
        }),
      byAlias(account),
    );
  };
  const { waits, move } = accountMovePolicy(choice, stallResumed, Date.now, set);
  const pick = (account: UsageLimitSourceAccount | null) => {
    const alias = account?.routerAlias ?? null;
    if (alias === (choice?.account ?? null)) return;
    if (
      threadId !== null &&
      account &&
      alias !== null &&
      accountMoveNeedsConfirm({
        contextTokens: props.projection ? threadContextTokens(props.projection) : null,
        preview: nextPreview,
        account: alias,
      })
    ) {
      const offersCompaction = canWaitForAccount && state.compactFirst === true;
      const message = [
        gt`Switching writes the whole context again on the new account, which uses much more quota.`,
        state.owner !== null && state.owner !== alias
          ? gt`The new account cannot use the previous account’s thinking, so it will be dropped.`
          : null,
        offersCompaction
          ? gt`Compacting first runs the compaction on the warm cache, so the new account writes only the summary.`
          : null,
      ]
        .filter(Boolean)
        .join(" ");
      Dialog.alert(gt`Switch this thread to ${{ account: label(account) }}?`, message, [
        { text: gt`Cancel`, style: "cancel" },
        ...(offersCompaction
          ? [{ text: gt`Compact first`, onPress: () => move(alias, true) }]
          : []),
        {
          text: offersCompaction ? gt`Switch now` : gt`Switch account`,
          onPress: () => move(alias),
        },
      ]);
      return;
    }
    move(alias);
  };

  const nextAlias = nextPreview.data ? previewAccount(nextPreview.data) : state.next;
  const next = byAlias(nextAlias);
  const afterCompaction = byAlias(previewAccount(compactionPreview.data));
  const current = nextPreview.data?.current ?? null;
  const routeNote = [
    next ? gt`Next request: ${{ account: accountShortLabel(next, state.accounts) }}` : undefined,
    afterCompaction && afterCompaction.routerAlias !== (current ?? nextAlias)
      ? gt`after compacting: ${{ account: accountShortLabel(afterCompaction, state.accounts) }}`
      : undefined,
  ]
    .filter(Boolean)
    .join(" · ");
  const rows = [
    { key: "auto", title: gt`Automatic`, detail: gt`Router picks`, account: null },
    ...state.accounts.map((account) => ({
      key: account.id,
      title: label(account),
      detail: [
        nextAlias === account.routerAlias ? gt`in use` : undefined,
        describe(account, locale, messages),
      ]
        .filter(Boolean)
        .join(" · "),
      account,
    })),
  ];

  return (
    <View>
      <Text className="px-5 pb-2 pt-7 text-sm font-t3-medium text-foreground-muted">
        {gt`${{ provider }} account`}
      </Text>
      <View className="mx-4 overflow-hidden rounded-2xl bg-grouped-card">
        {rows.map((row) => {
          const selected = (row.account?.routerAlias ?? null) === (choice?.account ?? null);
          return (
            <Pressable
              key={row.key}
              accessibilityRole="radio"
              accessibilityState={{ checked: selected, disabled }}
              disabled={disabled}
              onPress={() => pick(row.account)}
              className="min-h-11 flex-row items-center gap-3 border-b border-border-subtle bg-grouped-card px-4 py-2 active:bg-subtle"
            >
              <View className="flex-1">
                <Text className="text-sm font-t3-medium text-foreground" numberOfLines={1}>
                  {row.title}
                </Text>
                {row.detail ? (
                  <Text className="text-xs text-foreground-muted" numberOfLines={2}>
                    {row.detail}
                  </Text>
                ) : null}
              </View>
              <View className={cn(!selected && "opacity-0")}>
                <SymbolView
                  name="checkmark"
                  size={14}
                  tintColorClassName="accent-icon"
                  type="monochrome"
                />
              </View>
            </Pressable>
          );
        })}
        {canWaitForAccount ? (
          <View className="min-h-11 flex-row items-center justify-between border-b border-border-subtle bg-grouped-card px-4 py-1">
            <View className="flex-1">
              <Text className="text-sm font-t3-medium text-foreground">
                <T>Wait when it runs out</T>
              </Text>
              <Text className="text-xs text-foreground-muted">
                {waits
                  ? gt`On: waits for the account to reset.`
                  : resumesAt !== null
                    ? gt`Off until ${{ time: formatUpcomingTime(new Date(resumesAt).toISOString(), now, messages) }}, then waits again.`
                    : gt`Off: falls back to another account.`}
              </Text>
            </View>
            <ThemedSwitch
              accessibilityLabel={gt`Wait when it runs out`}
              disabled={disabled || !chosen?.routerAlias}
              value={waits}
              onValueChange={(stall) => {
                if (chosen?.routerAlias) set(chosen.routerAlias, stall);
              }}
            />
          </View>
        ) : null}
      </View>
      {routeNote ? (
        <Text className="mx-8 mt-2 text-xs text-foreground-muted">{routeNote}</Text>
      ) : null}
      {threadId === null ? null : (
        <Text className="mx-8 mt-2 text-xs text-foreground-muted">
          <T>Switching re-sends the thread's context as a cold cache write.</T>
        </Text>
      )}
      {error ? (
        <Text accessibilityRole="alert" className="mx-8 mt-1 text-xs text-destructive">
          {error}
        </Text>
      ) : null}
    </View>
  );
}
