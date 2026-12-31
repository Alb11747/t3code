import { useAtomRefresh, useAtomValue } from "@effect/atom-react";
import {
  accountReleaseCopy,
  groupAccountHolds,
  releasedHoldKeys,
  type RoutingHold,
} from "@t3tools/client-runtime/state/accountHolds";
import { waitLabel } from "@t3tools/client-runtime/state/claudeKeepWarm";
import {
  isAtomCommandInterrupted,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import type { ThreadAccountRouting } from "@t3tools/contracts/threadAccount.fork";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { msg } from "gt-i18n";
import { useEffect, useState } from "react";
import { Text, View } from "nitro-ui-renderer";

import { useFormattingLocale, useMessages } from "../../i18n/messages.ts";
import { useAppForeground, useIsFocused } from "../../lib/screenState.ts";
import { orchestrationEnvironment } from "../../state/orchestration.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { serverEnvironment, useEnvironmentScope } from "../../state/server.ts";
import { useDeadlinePassed } from "../../state/threadList.ts";
import { GroupedRow, GroupedSection } from "../../ui/Grouped.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { useTheme } from "../../ui/theme.ts";
import { confirmAlert, showAlert } from "../../ui/uikit.ts";

export function routesThreads(source: UsageLimitSourceSnapshot) {
  return source.accounts.some(
    (account) =>
      account.routerAlias !== undefined &&
      (account.driver === "claudeAgent" || account.driver === "codex"),
  );
}

const routesClaude = (source: UsageLimitSourceSnapshot) =>
  source.accounts.some(
    (account) => account.driver === "claudeAgent" && account.routerAlias !== undefined,
  );

// The thread and Usage screens mount separately but share one cached read per hub.
export function refreshHoldRouting(environmentId: EnvironmentId, matches = routesClaude) {
  const config = appAtomRegistry.get(serverEnvironment.configValueAtom(environmentId));
  for (const source of config?.usageLimitSources ?? []) {
    if (matches(source)) {
      appAtomRegistry.refresh(
        serverEnvironment.threadAccountRouting({ environmentId, input: { sourceId: source.id } }),
      );
    }
  }
}

type Release = NonNullable<NonNullable<ThreadAccountRouting>["releases"]>[number];

function useRouting(
  environmentId: EnvironmentId,
  sourceId: UsageLimitSourceSnapshot["id"],
  scope: "thread" | "usage",
) {
  const m = useMessages();
  const atom = serverEnvironment.threadAccountRouting(
    { environmentId, input: { sourceId } },
    scope,
  );
  const result = useAtomValue(atom);
  const refresh = useAtomRefresh(atom);
  const focused = useIsFocused();
  const foreground = useAppForeground();
  // The navigation stack can keep the screen mounted while another device changes routing.
  useEffect(() => {
    if (!focused || !foreground) return;
    const cached = appAtomRegistry.get(atom);
    if (
      !cached.waiting &&
      (!AsyncResult.isSuccess(cached) || Date.now() - cached.timestamp >= 30_000)
    )
      refresh();
  }, [atom, focused, foreground, refresh]);
  const allowed = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const canRestore = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const [pending, setPending] = useState(false);

  async function run<A>(perform: () => Promise<AsyncResult.AsyncResult<A, unknown>>) {
    if (pending || !allowed) return;
    setPending(true);
    const response = await perform();
    setPending(false);
    refresh();
    if (AsyncResult.isFailure(response)) {
      if (!isAtomCommandInterrupted(response)) {
        const cause = squashAtomCommandFailure(response);
        void showAlert(
          m(msg("Could not change the routing.")),
          cause instanceof Error ? cause.message : m(msg("An error occurred.")),
        );
      }
      return;
    }
    if (AsyncResult.isSuccess(response)) return response.value;
  }

  return {
    routing: AsyncResult.getOrElse(result, () => null),
    run,
    disabled: pending || !allowed,
    restore: (thread: Release["thread"]) =>
      thread === null
        ? undefined
        : {
            label: m(msg("Turn off")),
            disabled: pending || !allowed || !canRestore,
            onPress: () =>
              void run(() =>
                runAtomCommand(
                  appAtomRegistry,
                  orchestrationEnvironment.claudeKeepWarmAction,
                  {
                    environmentId,
                    input: { threadId: thread.id, action: "restore" },
                  },
                  { reportFailure: false },
                ),
              ),
          },
  };
}

// A release can outlive the hold and cover later turns without a hold notice.
export function ThreadReleaseCard({
  thread,
  threadRef,
}: {
  readonly thread: EnvironmentThreadShell;
  readonly threadRef: ScopedThreadRef;
}) {
  const claude = useAtomValue(
    serverEnvironment.providersValueAtom(threadRef.environmentId),
    (providers) =>
      providers?.some(
        (provider) =>
          provider.instanceId === thread.modelSelection.instanceId &&
          provider.driver === "claudeAgent",
      ),
  );
  const sources = useAtomValue(
    serverEnvironment.configValueAtom(threadRef.environmentId),
    (config) => config?.usageLimitSources,
  );
  if (!claude) return null;
  return (sources ?? []).map((source) =>
    routesClaude(source) ? (
      <ThreadRelease key={source.id} sourceId={source.id} threadRef={threadRef} />
    ) : null,
  );
}

function ThreadRelease({
  threadRef,
  sourceId,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly sourceId: UsageLimitSourceSnapshot["id"];
}) {
  const m = useMessages();
  const { routing, restore } = useRouting(threadRef.environmentId, sourceId, "thread");
  const release = routing?.releases?.find((row) => row.thread?.id === threadRef.threadId);
  const expired = useDeadlinePassed(release?.until ? Date.parse(release.until) : null);
  return release && !expired ? (
    <GroupedSection>
      <ReleaseRow
        title={m(msg("Run now is on"))}
        release={release}
        action={restore(release.thread)}
      />
    </GroupedSection>
  ) : null;
}

export function UsageRouting({
  environmentId,
  source,
  label,
}: {
  readonly environmentId: EnvironmentId;
  readonly source: UsageLimitSourceSnapshot;
  readonly label: string;
}) {
  const m = useMessages();
  const locale = useFormattingLocale();
  const { routing, run, disabled, restore } = useRouting(environmentId, source.id, "usage");
  const canClear = useAtomValue(
    serverEnvironment.clearThreadAccountMargin.permissionAtom(environmentId),
  );
  const canSet = useAtomValue(serverEnvironment.setThreadAccount.permissionAtom(environmentId));
  const canRelease = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAccountRelease.permissionAtom(environmentId),
  );
  const [ran, setRan] = useState<ReadonlySet<string>>(new Set());
  const held = groupAccountHolds(routing?.held, ran);
  // Each row keeps its own timer. The section disappears with its last timed release,
  // unless at least one release is permanent.
  const all = routing?.releases ?? [];
  const lastExpiry = all.reduce(
    (end, r) => (r.until ? Math.max(end, Date.parse(r.until)) : Infinity),
    0,
  );
  const allExpired = useDeadlinePassed(
    Number.isFinite(lastExpiry) && lastExpiry > 0 ? lastExpiry : null,
  );
  const releases = allExpired ? [] : all;
  if (
    !routing ||
    !(routing.pins.length || held.length || releases.length || routing.margins?.length)
  )
    return null;

  const nameOf = (alias: string) =>
    source.accounts.find((a) => a.routerAlias === alias)?.email ?? alias;
  const at = (iso: string) =>
    new Date(iso).toLocaleString(locale, { dateStyle: "medium", timeStyle: "short" });
  const until = (iso: string | undefined) => (iso ? m(msg`until ${{ time: at(iso) }}`) : undefined);
  const titleOf = ({ thread, session }: Pick<RoutingHold, "thread" | "session">) =>
    thread ? thread.title || m(msg("Untitled thread")) : `${session}…`;

  async function runAccount(account: string, holds: ReadonlyArray<RoutingHold>) {
    const release = await run(() =>
      runAtomCommand(
        appAtomRegistry,
        orchestrationEnvironment.claudeKeepWarmAccountRelease,
        {
          environmentId,
          input: { sourceId: source.id, account },
        },
        { reportFailure: false },
      ),
    );
    if (!release) return;
    setRan((current) => new Set([...current, ...releasedHoldKeys(holds, release)]));
    const copy = accountReleaseCopy(release, nameOf(account), m);
    void showAlert(copy.title, copy.description);
  }

  return (
    <View layout={{ paddingTop: 12, gap: 12 }}>
      <Heading text={m(msg`Routing · ${{ label }}`)} />
      {routing.pins.length > 0 ? (
        <GroupedSection title={m(msg("Pinned threads"))} separated>
          {routing.pins.map((pin) => {
            const thread = pin.thread;
            return (
              <Row
                key={`${thread?.id ?? pin.session}:${pin.account}`}
                title={titleOf(pin)}
                detail={[
                  nameOf(pin.account),
                  pin.stall
                    ? m(msg("waits when it runs out"))
                    : m(msg("falls back when it runs out")),
                  until(pin.expiresAt),
                  thread
                    ? pin.active
                      ? undefined
                      : m(msg("stored, not active"))
                    : m(msg("set outside T3")),
                ]}
                action={
                  thread
                    ? {
                        label: m(msg("Remove")),
                        disabled: disabled || !canSet,
                        onPress: () =>
                          void run(() =>
                            runAtomCommand(
                              appAtomRegistry,
                              serverEnvironment.setThreadAccount,
                              { environmentId, input: { threadId: thread.id, account: null } },
                              { reportFailure: false },
                            ),
                          ),
                      }
                    : undefined
                }
              />
            );
          })}
        </GroupedSection>
      ) : null}
      {held.length > 0 ? (
        <GroupedSection
          title={m(msg("Waiting for quota"))}
          {...(held.some((group) => group.runnable > 0)
            ? {
                footer: m(
                  msg(
                    "Run now skips the router's reserves for an account's waiting threads, each until its own reset. A thread can still move to another account once this one runs out.",
                  ),
                ),
              }
            : {})}
          separated
        >
          {held.map(({ account, holds, runnable, atLimit }) => (
            <View key={`account:${account ?? "unknown"}`}>
              <Row
                title={account === null ? m(msg("Unknown account")) : nameOf(account)}
                detail={[atLimit ? m(msg("At its limit")) : undefined]}
                action={
                  account === null || runnable === 0
                    ? undefined
                    : {
                        label:
                          runnable === 1
                            ? m(msg("Run now"))
                            : m(msg`Run all ${{ count: runnable }} now`),
                        disabled: disabled || !canRelease,
                        onPress: () => void runAccount(account, holds),
                      }
                }
              />
              {holds.map((hold) => (
                <Row
                  key={`${hold.thread?.id ?? hold.session}:${hold.kind}:${hold.releaseAt}`}
                  title={titleOf(hold)}
                  detail={[
                    waitLabel(
                      {
                        kind: hold.kind === "keep_warm" ? "stalled" : "held",
                        reason: hold.reason ?? null,
                      },
                      m,
                    ),
                    hold.resetAt ? m(msg`resets ${{ time: at(hold.resetAt) }}`) : undefined,
                  ]}
                />
              ))}
            </View>
          ))}
        </GroupedSection>
      ) : null}
      {releases.length ? (
        <GroupedSection title={m(msg("Run now is on"))} separated>
          {releases.map((release) => (
            <ReleaseRow
              key={release.thread?.id ?? release.session}
              title={titleOf(release)}
              release={release}
              action={restore(release.thread)}
            />
          ))}
        </GroupedSection>
      ) : null}
      {routing.margins?.length ? (
        <GroupedSection title={m(msg("Safety-margin overrides"))} separated>
          {routing.margins.map((margin) => (
            <Row
              key={margin.thread?.id ?? margin.session}
              title={titleOf(margin)}
              detail={[
                m(
                  msg`${{ percent: Math.round(margin.headroomScale * 100) }}% of the usual headroom`,
                ),
                margin.actor ? m(msg`set by ${{ actor: margin.actor }}`) : undefined,
                until(margin.expiresAt),
              ]}
              action={
                margin.thread
                  ? {
                      label: m(msg("Clear…")),
                      disabled: disabled || !canClear,
                      onPress: () => {
                        const thread = margin.thread;
                        if (!thread || disabled || !canClear) return;
                        void confirmAlert({
                          title: m(msg("Clear the safety-margin override?")),
                          message: m(
                            msg(
                              "The normal safety margin applies again. New requests from this thread may wait or start on another account sooner.",
                            ),
                          ),
                          confirmTitle: m(msg("Clear")),
                        }).then((confirmed) => {
                          if (confirmed)
                            void run(() =>
                              runAtomCommand(
                                appAtomRegistry,
                                serverEnvironment.clearThreadAccountMargin,
                                {
                                  environmentId,
                                  input: { sourceId: source.id, threadId: thread.id },
                                },
                                { reportFailure: false },
                              ),
                            );
                        });
                      },
                    }
                  : undefined
              }
            />
          ))}
        </GroupedSection>
      ) : null}
    </View>
  );
}

function Heading({ text }: { readonly text: string }) {
  const theme = useTheme();
  return (
    <Text fontSize={17} fontWeight="medium" color={theme.foreground} numberOfLines={0}>
      {text}
    </Text>
  );
}

type Action =
  | { readonly label: string; readonly disabled: boolean; readonly onPress: () => void }
  | undefined;

function ReleaseRow({
  title,
  release,
  action,
}: {
  readonly title: string;
  readonly release: Release;
  readonly action: Action;
}) {
  const m = useMessages();
  const locale = useFormattingLocale();
  const expired = useDeadlinePassed(release.until ? Date.parse(release.until) : null);
  if (expired) return null;
  return (
    <Row
      title={title}
      action={action}
      detail={[
        release.until
          ? m(
              msg`until ${{ time: new Date(release.until).toLocaleString(locale, { dateStyle: "medium", timeStyle: "short" }) }}`,
            )
          : m(msg("until you turn it off")),
        release.maxUsedPercent === undefined
          ? undefined
          : release.scope === "overall"
            ? m(msg`up to ${{ percent: release.maxUsedPercent }}% used across Claude accounts`)
            : m(msg`up to ${{ percent: release.maxUsedPercent }}% used`),
      ]}
    />
  );
}

function Row({
  title,
  detail,
  action,
}: {
  readonly title: string;
  readonly detail: readonly (string | undefined)[];
  readonly action?: Action;
}) {
  const theme = useTheme();
  const subtitle = detail.filter(Boolean).join(" · ");
  return (
    <GroupedRow
      title={title}
      {...(subtitle ? { subtitle, subtitleLines: 0 } : {})}
      accessory={
        action ? (
          <Pressable
            onPress={action.onPress}
            disabled={action.disabled}
            layout={{ minHeight: 44, justifyContent: "center", paddingLeft: 8 }}
          >
            <Text
              fontSize={15}
              fontWeight="medium"
              color={action.disabled ? theme.tertiary : theme.primaryText}
            >
              {action.label}
            </Text>
          </Pressable>
        ) : undefined
      }
    />
  );
}
