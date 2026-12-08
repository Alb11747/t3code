import { msg, T, useGT, useLocale, useMessages } from "gt-react-native";
import { useAtomValue } from "@effect/atom-react";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { previewAccount } from "@t3tools/client-runtime/thread-account-guard";
import { accountShortLabel } from "@t3tools/shared/hubAccountLabel";
import {
  type EnvironmentId,
  type ModelSelection,
  type RouterAccountAlias,
  type ThreadAccountChoice,
  type ThreadAccountPreview,
  type ThreadAccountState,
  type ThreadId,
  type UsageLimitSourceAccount,
  threadAccountChoiceFor,
  threadAccountChoiceResumesAt,
} from "@t3tools/contracts";
import { AsyncResult } from "effect/reactivity";
import { useState } from "react";
import { Pressable, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import * as Dialog from "../../components/ui/Dialog";
import { ThemedSwitch } from "../../components/ui/ThemedSwitch";
import type { MessageResolver } from "../../i18n/messages";
import { cn } from "../../lib/cn";
import { useDeadlinePassed, useNowMinuteMs } from "../../lib/clock";
import { formatUpcomingTime } from "../../lib/upcomingTime.fork";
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

function isMoveRefusal(cause: unknown): boolean {
  return (
    typeof cause === "object" &&
    cause !== null &&
    "requiresDropThinking" in cause &&
    cause.requiresDropThinking === true
  );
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
  const runSteer = useAtomCommand(serverEnvironment.steerThreadAccount, { reportFailure: false });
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
  const owner = byAlias(state.owner);
  const steered = byAlias(state.steer);
  const driver = state.accounts[0]?.driver;
  const provider = PROVIDER_NAMES[driver ?? ""] ?? gt`Provider`;
  const canWaitForAccount = driver === "claudeAgent";
  const disabled = pending || (threadId !== null && !permitted);

  async function run(
    perform: () => Promise<AsyncResult.AsyncResult<unknown, unknown>>,
    onMoveRefused?: () => void,
  ) {
    setPending(true);
    setError(null);
    const result = await perform();
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      // The owner can change after the sheet loaded; ask instead of showing the refusal.
      if (onMoveRefused && isMoveRefusal(cause)) onMoveRefused();
      else setError(cause instanceof Error ? cause.message : gt`Could not change the account.`);
    } else if (AsyncResult.isSuccess(result) && result.value === "pin-may-linger") {
      setError(
        gt`The thread’s choice was updated. The previous account pin may still be active on the router.`,
      );
    }
    query.refresh();
    nextPreview.refresh();
    compactionPreview.refresh();
  }
  const confirmMove = (
    account: UsageLimitSourceAccount,
    alias: RouterAccountAlias,
    stall: boolean,
  ) =>
    Dialog.confirm({
      title: gt`Switch this thread to ${{ account: label(account) }}?`,
      message: [
        gt`Earlier thinking will be dropped. It is tied to ${{ account: owner ? label(owner) : gt`the current account` }} and the new account cannot read it. Messages, tool results and files stay.`,
        gt`Switching re-sends the thread's context as a cold cache write.`,
      ].join(" "),
      confirmText: gt`Switch account`,
      destructive: true,
      onConfirm: () => set(alias, stall, true),
    });
  const set = (account: RouterAccountAlias | null, waitWhenOut: boolean, dropThinking = false) => {
    const stall = canWaitForAccount && waitWhenOut;
    if (threadId !== null) noteThreadAccountChange(props.environmentId, threadId);
    if (threadId === null) {
      onDraftChange?.(
        account === null
          ? null
          : { sourceId: state.sourceId, account, stall, instanceId: state.instanceId },
      );
      return;
    }
    const target = byAlias(account);
    void run(
      () =>
        runSet({
          environmentId: props.environmentId,
          input: {
            threadId,
            account,
            stall,
            reportPinWarning: true,
            ...(dropThinking ? { dropThinking } : {}),
          },
        }),
      target && account && !dropThinking ? () => confirmMove(target, account, stall) : undefined,
    );
  };
  const waits = choice ? choice.stall || stallResumed : false;
  const pick = (account: UsageLimitSourceAccount | null) => {
    const alias = account?.routerAlias ?? null;
    if (alias === (choice?.account ?? null)) return;
    const stall = waits;
    if (account && alias && owner && owner.routerAlias !== alias) {
      confirmMove(account, alias, stall);
      return;
    }
    set(alias, stall);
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
        steered?.routerAlias === account.routerAlias ? gt`new threads` : undefined,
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
        {chosen?.routerAlias && steered?.routerAlias !== chosen.routerAlias ? (
          <Pressable
            accessibilityRole="button"
            disabled={disabled}
            onPress={() =>
              void run(() =>
                runSteer({
                  environmentId: props.environmentId,
                  input: { instanceId: state.instanceId, account: chosen.routerAlias ?? null },
                }),
              )
            }
            className="min-h-11 justify-center bg-grouped-card px-4 py-2 active:bg-subtle"
          >
            <Text className="text-sm text-foreground">
              {gt`Use for new ${{ provider }} threads too`}
            </Text>
          </Pressable>
        ) : steered ? (
          <Pressable
            accessibilityRole="button"
            disabled={disabled}
            onPress={() =>
              void run(() =>
                runSteer({
                  environmentId: props.environmentId,
                  input: { instanceId: state.instanceId, account: null },
                }),
              )
            }
            className="min-h-11 justify-center bg-grouped-card px-4 py-2 active:bg-subtle"
          >
            <Text className="text-sm text-foreground">
              {gt`Stop sending new ${{ provider }} threads to ${{ account: label(steered) }}`}
            </Text>
          </Pressable>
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
