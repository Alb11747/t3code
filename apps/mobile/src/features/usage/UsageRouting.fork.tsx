import { T, useGT, useLocale, useMessages } from "gt-react-native";
import { useAtomValue } from "@effect/atom-react";
import {
  accountReleaseCopy,
  groupAccountHolds,
  releasedHoldKeys,
  type RoutingHold,
} from "@t3tools/client-runtime/state/accountHolds";
import { waitLabel } from "@t3tools/client-runtime/state/claudeKeepWarm";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { RouterProvider, ThreadAccountRouting } from "@t3tools/contracts/threadAccount.fork";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useState } from "react";
import { Pressable, View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import * as Dialog from "../../components/ui/Dialog";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";

const ROUTER_PROVIDERS = [
  { provider: "claude", driver: "claudeAgent", name: "Claude" },
  { provider: "codex", driver: "codex", name: "Codex" },
] as const satisfies ReadonlyArray<{ provider: RouterProvider; driver: string; name: string }>;

/** Fork: whether a hub snapshot lists quota-router accounts, so its routing is worth reading. */
export function routesThreads(source: UsageLimitSourceSnapshot): boolean {
  return source.accounts.some(
    (account) =>
      account.routerAlias !== undefined &&
      ROUTER_PROVIDERS.some((entry) => entry.driver === account.driver),
  );
}

/**
 * Fork: a CLI Proxy hub's pins and held requests, as its quota router lists them. Renders nothing while
 * loading, on a read failure (stock hubs have no control endpoint) or with nothing to show.
 */
export function UsageRouting(props: {
  readonly environmentId: EnvironmentId;
  readonly source: UsageLimitSourceSnapshot;
  readonly label: string;
}) {
  const gt = useGT();
  const locale = useLocale();
  const messages = useMessages();
  const query = useEnvironmentQuery<ThreadAccountRouting, unknown>(
    serverEnvironment.threadAccountRouting({
      environmentId: props.environmentId,
      input: { sourceId: props.source.id },
    }),
  );
  const runSet = useAtomCommand(serverEnvironment.setThreadAccount, { reportFailure: false });
  const permitted = useAtomValue(
    serverEnvironment.setThreadAccount.permissionAtom(props.environmentId),
  );
  const runClearMargin = useAtomCommand(serverEnvironment.clearThreadAccountMargin, {
    reportFailure: false,
  });
  const clearMarginPermitted = useAtomValue(
    serverEnvironment.clearThreadAccountMargin.permissionAtom(props.environmentId),
  );
  const runAccountRelease = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAccountRelease, {
    reportFailure: false,
  });
  const releasePermitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAccountRelease.permissionAtom(props.environmentId),
  );
  const runThreadAction = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAction, {
    reportFailure: false,
  });
  const threadActionPermitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(props.environmentId),
  );
  const [ran, setRan] = useState<ReadonlySet<string>>(new Set());
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const routing = query.data;
  const heldAccounts = groupAccountHolds(routing?.held, ran);
  if (
    !routing ||
    (routing.pins.length === 0 &&
      heldAccounts.length === 0 &&
      !routing.releases?.length &&
      !routing.margins?.length)
  ) {
    return null;
  }

  const { environmentId, source } = props;
  const disabled = pending || !permitted;
  const nameOf = (alias: string) => {
    const account = source.accounts.find((candidate) => candidate.routerAlias === alias);
    return account?.email ?? alias;
  };
  const at = (iso: string) =>
    new Date(iso).toLocaleString(locale, { dateStyle: "medium", timeStyle: "short" });
  const until = (iso: string | undefined) => (iso ? gt`until ${{ time: at(iso) }}` : undefined);
  const titleOf = (thread: { readonly title: string } | null, session: string | null) =>
    thread ? thread.title || gt`Untitled thread` : `${session}…`;

  async function run(perform: () => Promise<AsyncResult.AsyncResult<unknown, unknown>>) {
    setPending(true);
    setError(null);
    const result = await perform();
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(cause instanceof Error ? cause.message : gt`Could not change the routing.`);
    }
    query.refresh();
  }

  async function runAccount(account: string, holds: ReadonlyArray<RoutingHold>) {
    setPending(true);
    setError(null);
    const result = await runAccountRelease({
      environmentId,
      input: { sourceId: source.id, account },
    });
    setPending(false);
    query.refresh();
    // Dialogs, since this section goes away once nothing is held.
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      Dialog.alert(
        gt`Could not run ${{ account: nameOf(account) }}'s held threads`,
        cause instanceof Error ? cause.message : gt`An error occurred.`,
      );
      return;
    }
    const release = result.value;
    setRan((current) => new Set([...current, ...releasedHoldKeys(holds, release)]));
    const { title, description } = accountReleaseCopy(release, nameOf(account), messages);
    Dialog.alert(title, description);
  }

  return (
    <View className="gap-3 rounded-xl border border-border-subtle p-4">
      <Text className="text-base font-t3-medium text-foreground">
        {gt`Routing · ${{ label: props.label }}`}
      </Text>
      {routing.pins.length > 0 ? (
        <Text className="text-xs text-foreground-muted">
          <T>Pinned threads</T>
        </Text>
      ) : null}
      {routing.pins.map((pin) => {
        const thread = pin.thread;
        const detail = [
          nameOf(pin.account),
          pin.stall ? gt`waits when it runs out` : gt`falls back when it runs out`,
          until(pin.expiresAt),
          thread ? (pin.active ? undefined : gt`stored, not active`) : gt`set outside T3`,
        ];
        return thread ? (
          <Row
            key={`thread:${thread.id}`}
            title={thread.title || gt`Untitled thread`}
            detail={detail}
            action={{
              label: gt`Remove`,
              disabled,
              onPress: () =>
                void run(() =>
                  runSet({ environmentId, input: { threadId: thread.id, account: null } }),
                ),
            }}
          />
        ) : (
          <Row
            key={`session:${pin.session}:${pin.account}`}
            title={`${pin.session}…`}
            detail={detail}
          />
        );
      })}
      {heldAccounts.length > 0 ? (
        <Text className="text-xs text-foreground-muted">
          <T>Waiting for quota</T>
        </Text>
      ) : null}
      {heldAccounts.some((entry) => entry.runnable > 0) ? (
        <Text className="text-xs text-foreground-muted">
          <T>
            Run now skips the router's reserves for an account's waiting threads, each until its own
            reset. A thread can still move to another account once this one runs out.
          </T>
        </Text>
      ) : null}
      {heldAccounts.map(({ account, holds, runnable, atLimit }) => (
        <View key={`account:${account ?? "unknown"}`}>
          <Row
            title={account === null ? gt`Unknown account` : nameOf(account)}
            detail={[atLimit ? gt`At its limit` : undefined]}
            action={
              account === null || runnable === 0
                ? undefined
                : {
                    label: runnable === 1 ? gt`Run now` : gt`Run all ${{ count: runnable }} now`,
                    disabled: pending || !releasePermitted,
                    onPress: () => void runAccount(account, holds),
                  }
            }
          />
          {holds.map((hold) => (
            <Row
              key={`${hold.thread?.id ?? hold.session}:${hold.kind}`}
              title={titleOf(hold.thread, hold.session)}
              detail={[
                waitLabel(
                  {
                    kind: hold.kind === "keep_warm" ? "stalled" : "held",
                    reason: hold.reason ?? null,
                  },
                  messages,
                ),
                hold.resetAt ? gt`resets ${{ time: at(hold.resetAt) }}` : undefined,
              ]}
            />
          ))}
        </View>
      ))}
      {routing.releases?.length ? (
        <Text className="text-xs text-foreground-muted">
          <T>Run now is on</T>
        </Text>
      ) : null}
      {routing.releases?.map(({ thread, session, ...release }) => (
        <Row
          key={`release:${thread?.id ?? session}`}
          title={titleOf(thread, session)}
          detail={[
            until(release.until) ?? gt`until you turn it off`,
            release.maxUsedPercent === undefined
              ? undefined
              : release.scope === "overall"
                ? gt`up to ${{ percent: release.maxUsedPercent }}% used across Claude accounts`
                : gt`up to ${{ percent: release.maxUsedPercent }}% used`,
          ]}
          action={
            thread
              ? {
                  label: gt`Turn off`,
                  disabled: pending || !threadActionPermitted,
                  onPress: () =>
                    void run(() =>
                      runThreadAction({
                        environmentId,
                        input: { threadId: thread.id, action: "restore" },
                      }),
                    ),
                }
              : undefined
          }
        />
      ))}
      {routing.margins?.length ? (
        <Text className="text-xs text-foreground-muted">
          <T>Safety-margin overrides</T>
        </Text>
      ) : null}
      {routing.margins?.map(({ thread, session, ...margin }) => (
        <Row
          key={`margin:${thread?.id ?? session}`}
          title={titleOf(thread, session)}
          detail={[
            gt`${{ percent: Math.round(margin.headroomScale * 100) }}% of the usual headroom`,
            margin.actor ? gt`set by ${{ actor: margin.actor }}` : undefined,
            until(margin.expiresAt),
          ]}
          action={
            thread
              ? {
                  label: gt`Clear…`,
                  disabled: pending || !clearMarginPermitted,
                  onPress: () =>
                    void Dialog.confirm({
                      title: gt`Clear the safety-margin override?`,
                      message: gt`The normal safety margin applies again. New requests from this thread may wait or start on another account sooner.`,
                      confirmText: gt`Clear`,
                      onConfirm: () =>
                        void run(() =>
                          runClearMargin({
                            environmentId,
                            input: { sourceId: source.id, threadId: thread.id },
                          }),
                        ),
                    }),
                }
              : undefined
          }
        />
      ))}
      {error ? (
        <Text accessibilityRole="alert" className="text-xs text-destructive">
          {error}
        </Text>
      ) : null}
    </View>
  );
}

function Row(props: {
  readonly title: string;
  readonly detail: ReadonlyArray<string | undefined>;
  readonly action?:
    | { readonly label: string; readonly disabled: boolean; readonly onPress: () => void }
    | undefined;
}) {
  const detail = props.detail.filter(Boolean).join(" · ");
  return (
    <View className="min-h-11 flex-row items-center gap-3">
      <View className="min-w-0 flex-1">
        <Text className="text-sm font-t3-medium text-foreground" numberOfLines={1}>
          {props.title}
        </Text>
        {detail ? (
          <Text className="text-xs text-foreground-muted" numberOfLines={2}>
            {detail}
          </Text>
        ) : null}
      </View>
      {props.action ? (
        <Pressable
          accessibilityRole="button"
          disabled={props.action.disabled}
          onPress={props.action.onPress}
          className="min-h-11 justify-center px-2 active:opacity-60 disabled:opacity-45"
        >
          <Text className="text-sm font-t3-medium text-primary">{props.action.label}</Text>
        </Pressable>
      ) : null}
    </View>
  );
}
