import { T, Var, useGT, useMessages } from "gt-react";
import { useAtomValue } from "@effect/atom-react";
import { waitLabel } from "@t3tools/client-runtime/state/claudeKeepWarm";
import {
  type AtomCommandResult,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type {
  EnvironmentId,
  ThreadAccountRouting,
  ThreadId,
  UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";
import { type ReactNode, useState } from "react";

import { usePrimarySettings } from "../../hooks/useSettings";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { accountLabel, accountWindows } from "../chat/threadAccountChoice.fork";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { toastManager } from "../ui/toast";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";

// The drivers the quota router routes.
const ROUTER_DRIVERS: ReadonlyArray<string> = ["claudeAgent", "codex"];

/** Fork: whether a hub snapshot lists quota-router accounts, so its routing is worth reading. */
export function routesThreads(source: UsageLimitSourceSnapshot): boolean {
  return source.accounts.some(
    (account) => account.routerAlias !== undefined && ROUTER_DRIVERS.includes(account.driver),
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
  const query = useEnvironmentQuery(
    serverEnvironment.threadAccountRouting({
      environmentId: props.environmentId,
      input: { sourceId: props.source.id },
    }),
  );
  const routing = query.data;
  if (
    !routing ||
    (routing.pins.length === 0 &&
      !routing.held?.length &&
      !routing.releases?.length &&
      !routing.margins?.length)
  ) {
    return null;
  }
  return <RoutingSection {...props} routing={routing} refresh={query.refresh} />;
}

function RoutingSection(props: {
  readonly environmentId: EnvironmentId;
  readonly source: UsageLimitSourceSnapshot;
  readonly label: string;
  readonly routing: NonNullable<ThreadAccountRouting>;
  readonly refresh: () => void;
}) {
  const gt = useGT();
  const messages = useMessages();
  const { environmentId, source, routing } = props;
  const [busy, setBusy] = useState(false);
  const runSet = useAtomCommand(serverEnvironment.setThreadAccount, { reportFailure: false });
  const permitted = useAtomValue(serverEnvironment.setThreadAccount.permissionAtom(environmentId));
  const runAccountRelease = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAccountRelease, {
    reportFailure: false,
  });
  const releasePermitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAccountRelease.permissionAtom(environmentId),
  );
  const runThreadAction = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAction, {
    reportFailure: false,
  });
  const threadActionPermitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  // The refresh after a run can still list a request the router is about to forward. Its next hold
  // has another `releaseAt`, so it shows again.
  const [ran, setRan] = useState<ReadonlySet<string>>(new Set());
  const holdKey = (hold: {
    readonly thread: { readonly id: ThreadId } | null;
    readonly releaseAt: string;
  }) => `${hold.thread?.id}:${hold.releaseAt}`;
  const held = (routing.held ?? []).filter((hold) => !ran.has(holdKey(hold)));
  const heldByAccount = new Map<string | null, typeof held>();
  for (const hold of held) {
    heldByAccount.set(hold.account, [...(heldByAccount.get(hold.account) ?? []), hold]);
  }
  const nameOf = (alias: string) => {
    const account = source.accounts.find((candidate) => candidate.routerAlias === alias);
    return account ? accountLabel(account) : alias;
  };
  const timestampFormat = usePrimarySettings((settings) => settings.timestampFormat);
  const until = (iso: string | undefined) =>
    iso
      ? gt`until ${{ time: formatUpcomingTimestamp(iso, timestampFormat, undefined, undefined, messages) }}`
      : undefined;
  const resets = (iso: string | null) =>
    iso
      ? gt`resets ${{ time: formatUpcomingTimestamp(iso, timestampFormat, undefined, undefined, messages) }}`
      : undefined;
  const sessionTitle = (
    thread: { readonly id: ThreadId; readonly title: string } | null,
    session: string | null,
  ) =>
    thread ? (
      <Link
        to="/$environmentId/$threadId"
        params={{ environmentId, threadId: thread.id }}
        className="truncate hover:underline"
      >
        {thread.title || gt`Untitled thread`}
      </Link>
    ) : (
      <span className="font-mono">{session}…</span>
    );

  async function run(title: string, action: () => Promise<AtomCommandResult<unknown, unknown>>) {
    setBusy(true);
    const result = await action();
    setBusy(false);
    if (result._tag === "Failure") {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title,
        description: cause instanceof Error ? cause.message : gt`An error occurred.`,
      });
    }
    props.refresh();
  }

  async function runAccount(account: string) {
    setBusy(true);
    const result = await runAccountRelease({
      environmentId,
      input: { sourceId: source.id, account },
    });
    setBusy(false);
    props.refresh();
    if (result._tag === "Failure") {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: gt`Could not run ${{ account: nameOf(account) }}'s held threads`,
        description: cause instanceof Error ? cause.message : gt`An error occurred.`,
      });
      return;
    }
    const { released, skipped, failed } = result.value;
    const done = held.filter(
      (hold) => hold.account === account && hold.thread && released.includes(hold.thread.id),
    );
    setRan((current) => new Set([...current, ...done.map(holdKey)]));
    const problems = [
      ...failed.map((entry) => entry.detail),
      ...skipped.map((entry) => entry.reason),
    ];
    toastManager.add({
      type: failed.length > 0 ? "warning" : released.length > 0 ? "success" : "info",
      title:
        released.length === 0
          ? gt`No held threads ran on ${{ account: nameOf(account) }}`
          : released.length === 1
            ? gt`Ran 1 held thread on ${{ account: nameOf(account) }}`
            : gt`Ran ${{ released: released.length }} held threads on ${{ account: nameOf(account) }}`,
      description: [
        skipped.length > 0 ? gt`${{ count: skipped.length }} skipped.` : undefined,
        failed.length > 0 ? gt`${{ count: failed.length }} failed.` : undefined,
        ...new Set(problems),
      ]
        .filter(Boolean)
        .join(" "),
    });
  }

  const removePin = (threadId: ThreadId) =>
    run(gt`Could not set the thread back to Automatic`, () =>
      runSet({ environmentId, input: { threadId, account: null } }),
    );

  const turnOff = (threadId: ThreadId) =>
    run(gt`Could not turn Run now off`, () =>
      runThreadAction({ environmentId, input: { threadId, action: "restore" } }),
    );

  return (
    <section className="flex flex-col gap-3 rounded-xl border p-4">
      <h2 className="text-sm font-medium">
        <T>
          Routing · <Var>{props.label}</Var>
        </T>
      </h2>
      {routing.pins.length > 0 ? (
        <div className="flex flex-col gap-1">
          <h3 className="text-xs text-muted-foreground">
            <T>Pinned threads</T>
          </h3>
          {routing.pins.map((pin) => {
            const detail = [
              nameOf(pin.account),
              pin.stall ? gt`waits when it runs out` : gt`falls back when it runs out`,
              until(pin.expiresAt),
            ]
              .filter(Boolean)
              .join(" · ");
            return pin.thread ? (
              <RoutingRow
                key={`thread:${pin.thread.id}`}
                title={sessionTitle(pin.thread, null)}
                detail={detail}
                inactive={
                  pin.active
                    ? undefined
                    : gt`The hub does not list this pin. The next turn pins it again.`
                }
                action={
                  <Button
                    size="xs"
                    variant="ghost"
                    disabled={busy || !permitted}
                    onClick={() => void removePin(pin.thread!.id)}
                  >
                    <T>Remove</T>
                  </Button>
                }
              />
            ) : (
              <RoutingRow
                key={`session:${pin.session}:${pin.account}`}
                title={sessionTitle(null, pin.session)}
                detail={detail}
                note={gt`set outside T3`}
              />
            );
          })}
        </div>
      ) : null}
      {held.length > 0 ? (
        <div className="flex flex-col gap-1">
          <h3 className="text-xs text-muted-foreground">
            <T>Waiting for quota</T>
          </h3>
          {[...heldByAccount].map(([account, holds]) => {
            // An account at its own limit runs only a cold thread that may go elsewhere; the server
            // skips the rest.
            const usedUp = accountUsedUp(source, account);
            const runnable = holds.filter(
              (hold) => !usedUp || (hold.kind !== "keep_warm" && !waitsForAccount(routing, hold)),
            );
            const threads = new Set(runnable.flatMap((hold) => hold.thread?.id ?? [])).size;
            return (
              <div key={account ?? "unknown"} className="flex flex-col">
                <div className="flex min-h-7 items-center gap-2 text-sm">
                  <span className="min-w-0 flex-1 truncate font-medium">
                    {account === null ? gt`Unknown account` : nameOf(account)}
                  </span>
                  {usedUp && threads === 0 ? (
                    <span className="text-xs text-muted-foreground">
                      <T>At its limit</T>
                    </span>
                  ) : null}
                  {account === null || threads === 0 ? null : (
                    <Tooltip>
                      <TooltipTrigger
                        render={
                          <Button
                            size="xs"
                            variant="outline"
                            disabled={busy || !releasePermitted}
                            onClick={() => void runAccount(account)}
                          >
                            {threads === 1 ? gt`Run now` : gt`Run all ${{ count: threads }} now`}
                          </Button>
                        }
                      />
                      <TooltipPopup side="top">
                        <T>
                          Skips the router's reserves for these threads, each until its own reset. A
                          thread can still move to another account once this one runs out.
                        </T>
                      </TooltipPopup>
                    </Tooltip>
                  )}
                </div>
                {holds.map((hold) => (
                  <RoutingRow
                    key={`${hold.thread?.id ?? hold.session}:${hold.kind}`}
                    title={sessionTitle(hold.thread, hold.session)}
                    detail={[
                      waitLabel(
                        {
                          kind: hold.kind === "keep_warm" ? "stalled" : "held",
                          reason: hold.reason ?? null,
                        },
                        messages,
                      ),
                      resets(hold.resetAt),
                    ]
                      .filter(Boolean)
                      .join(" · ")}
                  />
                ))}
              </div>
            );
          })}
        </div>
      ) : null}
      {routing.releases?.length ? (
        <div className="flex flex-col gap-1">
          <h3 className="text-xs text-muted-foreground">
            <T>Run now is on</T>
          </h3>
          {routing.releases.map(({ thread, session, ...release }) => (
            <RoutingRow
              key={`release:${thread?.id ?? session}`}
              title={sessionTitle(thread, session)}
              detail={[
                until(release.until) ?? gt`until you turn it off`,
                release.maxUsedPercent === undefined
                  ? undefined
                  : release.scope === "overall"
                    ? gt`up to ${{ percent: release.maxUsedPercent }}% used across Claude accounts`
                    : gt`up to ${{ percent: release.maxUsedPercent }}% used`,
              ]
                .filter(Boolean)
                .join(" · ")}
              action={
                thread ? (
                  <Button
                    size="xs"
                    variant="ghost"
                    disabled={busy || !threadActionPermitted}
                    onClick={() => void turnOff(thread.id)}
                  >
                    <T>Turn off</T>
                  </Button>
                ) : undefined
              }
            />
          ))}
        </div>
      ) : null}
      {routing.margins?.length ? (
        <div className="flex flex-col gap-1">
          <h3 className="text-xs text-muted-foreground">
            <T>Safety-margin overrides</T>
          </h3>
          {routing.margins.map((margin) => (
            <RoutingRow
              key={`margin:${margin.thread?.id ?? margin.session}`}
              title={sessionTitle(margin.thread, margin.session)}
              detail={[
                gt`${{ percent: Math.round(margin.headroomScale * 100) }}% of the usual headroom`,
                margin.actor ? gt`set by ${{ actor: margin.actor }}` : undefined,
                until(margin.expiresAt),
              ]
                .filter(Boolean)
                .join(" · ")}
            />
          ))}
        </div>
      ) : null}
    </section>
  );
}

function accountUsedUp(source: UsageLimitSourceSnapshot, alias: string | null): boolean {
  const account = source.accounts.find((candidate) => candidate.routerAlias === alias);
  if (account === undefined) return false;
  const { session, weekly } = accountWindows(account);
  return (session?.usedPercent ?? 0) >= 100 || (weekly?.usedPercent ?? 0) >= 100;
}

/** Whether the held thread's own pin waits for its account. */
function waitsForAccount(
  routing: NonNullable<ThreadAccountRouting>,
  hold: NonNullable<NonNullable<ThreadAccountRouting>["held"]>[number],
): boolean {
  return routing.pins.some(
    (pin) => pin.stall && pin.account === hold.account && pin.thread?.id === hold.thread?.id,
  );
}

function RoutingRow(props: {
  readonly title: ReactNode;
  readonly detail: string;
  /** Why a choice T3 stores is not active on the hub. */
  readonly inactive?: string | undefined;
  readonly note?: string;
  readonly action?: ReactNode;
}) {
  return (
    <div className="flex min-h-7 items-center gap-2 text-sm">
      <span className="flex min-w-0 flex-1 items-center gap-1.5">
        <span className="min-w-0 truncate">{props.title}</span>
        {props.inactive ? (
          <Badge size="sm" variant="warning" title={props.inactive}>
            <T>stored, not active</T>
          </Badge>
        ) : null}
        {props.note ? (
          <Badge size="sm" variant="secondary">
            {props.note}
          </Badge>
        ) : null}
      </span>
      <span className="min-w-0 truncate text-xs text-muted-foreground">{props.detail}</span>
      {props.action}
    </div>
  );
}
