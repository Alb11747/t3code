import { m, type MessageResolver } from "~/i18n/messages";
import { msg, useGT, T } from "gt-react";
import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import {
  DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES,
  hasHoldAccountAlternative,
  hasHoldAccountChoice,
  type ClaudeKeepWarmAction,
  type ClaudeKeepWarmActionInput,
  type ClaudeKeepWarmHold,
  type EnvironmentId,
  type ThreadId,
} from "@t3tools/contracts";
import { type TimestampFormat } from "@t3tools/contracts/settings";
import { EllipsisIcon, HourglassIcon, SnowflakeIcon } from "lucide-react";
import { useState } from "react";

import { useThreadActions } from "../../hooks/useThreadActions";
import { useNowMinute } from "../../hooks/useNowMinute";
import { useQuietThreadShell } from "../../state/entities";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useAtomCommand } from "../../state/use-atom-command";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { toastManager } from "../ui/toast";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import { composerFloatingLayerProps } from "./composerEventScope";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import { openThreadAccountPicker } from "./threadAccountChoice";
import { useThreadAccountState } from "./ThreadAccountPicker";
import { confirmAccountForSend, useCompactionAccountNote } from "./threadAccountSendGuard";

type StallProps = {
  environmentId: EnvironmentId;
  threadId: ThreadId;
  hold: ClaudeKeepWarmHold;
  snoozedUntil: string | null;
  timestampFormat: TimestampFormat;
};

/**
 * Fork: the quota router holds this Claude turn's requests, to keep its prompt cache warm,
 * because the thread's pin waits for its account, because its account hit a short-session cap, or
 * because its account is ahead of its usage pace.
 */
export function keepWarmStallBannerItem(
  props: StallProps,
  resolve: MessageResolver = m,
): ComposerBannerStackItem {
  const { hold, timestampFormat } = props;
  const reset = formatUpcomingTimestamp(hold.resetAt, timestampFormat);
  const releaseAt = formatUpcomingTimestamp(hold.releaseAt, timestampFormat);
  const id = `keep-warm-stall:${props.threadId}`;
  if (hold.released) {
    return {
      id,
      variant: "info",
      icon: <SnowflakeIcon />,
      title: resolve(msg("Usage hold overridden")),
      description: resolve(
        msg("Requests may run until {time}.", {
          time: formatUpcomingTimestamp(hold.overrideUntil ?? hold.resetAt, timestampFormat),
        }),
      ),
      actions: <StallActions key={hold.resetAt} {...props} />,
    };
  }
  if (hold.protectedReserve) {
    const account = hold.account ?? resolve(msg("the chosen account"));
    return {
      id,
      variant: "warning",
      icon: <HourglassIcon />,
      title: resolve(msg("Held by the router’s usage reserve")),
      description: hold.resetUnknown
        ? resolve(
            msg(
              "The router protects the usage reserve on {account} and checks again at {releaseAt}.",
              { account, releaseAt },
            ),
          )
        : resolve(
            msg(
              "The router is protecting the usage reserve on {account}. The usage window resets {resetAt}. The router checks again {releaseAt}.",
              { account, resetAt: reset, releaseAt },
            ),
          ),
      actions: <StallActions key={hold.resetAt} {...props} />,
    };
  }
  if (hold.reason === "short_cap") {
    const capped = hold.account ?? resolve(msg("This account"));
    return {
      id,
      variant: "warning",
      icon: <HourglassIcon />,
      title: resolve(msg("{account} reached its short-session cap", { account: capped })),
      description: resolve(
        msg(
          "The rest of its 5-hour limit, which resets {resetAt}, is kept for long-running threads. It checks again {releaseAt}.",
          {
            resetAt: reset,
            releaseAt: formatUpcomingTimestamp(hold.releaseAt, timestampFormat),
          },
        ),
      ),
      actions: <StallActions key={hold.resetAt} {...props} />,
    };
  }
  // The account has quota left; the router spreads it over the window, whatever the thread's pin.
  if (hold.kind === "pin" && hold.paced) {
    const paced = hold.account ?? resolve(msg("This account"));
    return {
      id,
      variant: "warning",
      icon: <HourglassIcon />,
      title: resolve(msg("Paced on {account}", { account: paced })),
      description: resolve(
        msg(
          "{account} is ahead of its usage pace, so this thread waits until it is back on pace {resetAt}. It checks again {releaseAt}.",
          {
            account: paced,
            resetAt: reset,
            releaseAt: formatUpcomingTimestamp(hold.releaseAt, timestampFormat),
          },
        ),
      ),
      actions: <StallActions key={hold.resetAt} {...props} />,
    };
  }
  if (hold.kind === "pin") {
    const pinned = hold.account ?? resolve(msg("the chosen account"));
    return {
      id,
      variant: "warning",
      icon: <HourglassIcon />,
      title: resolve(msg("Waiting for {account}", { account: pinned })),
      description: hold.resetUnknown
        ? resolve(
            msg("The router cannot use {account} right now. It checks again {releaseAt}.", {
              account: pinned,
              releaseAt: formatUpcomingTimestamp(hold.releaseAt, timestampFormat),
            }),
          )
        : resolve(
            hold.waitingForAccount
              ? msg("This thread is set to wait for {account}, which resets {resetAt}.", {
                  account: pinned,
                  resetAt: reset,
                })
              : msg(
                  "The router is holding requests on {account}. The usage window resets {resetAt}.",
                  {
                    account: pinned,
                    resetAt: reset,
                  },
                ),
          ),
      actions: <StallActions key={hold.resetAt} {...props} />,
    };
  }
  const account = hold.account
    ? resolve(msg("Claude account {account}", { account: hold.account }))
    : "Claude";
  return {
    id,
    variant: "warning",
    icon: <SnowflakeIcon />,
    title: resolve(msg("Stalled to keep cache warm")),
    description: hold.paced
      ? resolve(
          msg("{account} is ahead of its usage pace until {resetAt}. Next request {releaseAt}.", {
            account,
            resetAt: reset,
            releaseAt: formatUpcomingTimestamp(hold.releaseAt, timestampFormat),
          }),
        )
      : hold.window === "7d"
        ? resolve(
            msg(
              "{account} is nearly out of its weekly limit, which resets {resetAt}. Next request {releaseAt}.",
              {
                account,
                resetAt: reset,
                releaseAt: formatUpcomingTimestamp(hold.releaseAt, timestampFormat),
              },
            ),
          )
        : resolve(
            msg(
              "{account} is nearly out of its 5-hour limit, which resets {resetAt}. Next request {releaseAt}.",
              {
                account,
                resetAt: reset,
                releaseAt: formatUpcomingTimestamp(hold.releaseAt, timestampFormat),
              },
            ),
          ),
    actions: <StallActions key={hold.resetAt} {...props} />,
  };
}

const ACTION_FAILURES: Record<ClaudeKeepWarmAction, string> = {
  release: msg("Could not run now"),
  restore: msg("Could not restore the hold"),
  switch: msg("Could not switch accounts"),
  compact: msg("Could not compact the thread"),
  pause: msg("Could not pause the thread"),
  stop_waiting: msg("Could not allow fallback"),
};

function StallActions({ environmentId, threadId, hold, snoozedUntil }: StallProps) {
  const gt = useGT();
  const now = Date.parse(`${useNowMinute()}:00Z`);
  const runAction = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAction, {
    reportFailure: false,
  });
  const permitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const { snoozeThread, unsnoozeThread } = useThreadActions();
  const [pending, setPending] = useState(false);
  const snoozed = snoozedUntil !== null && Date.parse(snoozedUntil) === Date.parse(hold.resetAt);
  // Fork: the composer's account picker, which a bound conversation needs to move at all.
  const threadRef = scopeThreadRef(environmentId, threadId);
  const shell = useQuietThreadShell(threadRef);
  const accounts = useThreadAccountState({
    environmentId,
    threadId,
    modelSelection: shell?.modelSelection ?? null,
  }).data;
  const chooseAccount = () => openThreadAccountPicker(scopedThreadKey(threadRef));
  // The chip's target uses the composer's model, which is the thread's unless changed unsent.
  const accountTarget = shell
    ? { environmentId, threadId, modelSelection: shell.modelSelection }
    : null;
  const compactionNote = useCompactionAccountNote(accountTarget);

  async function act(
    action: ClaudeKeepWarmAction,
    timing?: Pick<ClaudeKeepWarmActionInput, "untilReset">,
  ) {
    setPending(true);
    // Compacting continues the thread on whichever account the router places it.
    if (
      action === "compact" &&
      accountTarget !== null &&
      !(await confirmAccountForSend(scopedThreadKey(threadRef), accountTarget, "compaction"))
    ) {
      setPending(false);
      return;
    }
    const result = await runAction({ environmentId, input: { threadId, action, ...timing } });
    setPending(false);
    if (result._tag === "Failure") {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: m(ACTION_FAILURES[action]),
        description: cause instanceof Error ? cause.message : m(msg("An error occurred.")),
      });
    }
  }

  async function toggleSnooze() {
    setPending(true);
    const target = { environmentId, threadId };
    const result = snoozed
      ? await unsnoozeThread(target)
      : await snoozeThread(target, hold.resetAt);
    setPending(false);
    if (result._tag === "Failure") {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: snoozed ? gt("Could not wake thread") : gt("Could not snooze thread"),
        description: cause instanceof Error ? cause.message : gt("An error occurred."),
      });
    }
  }

  const disabled = pending || !permitted;
  if (hold.released) {
    return (
      <Button size="xs" variant="ghost" disabled={disabled} onClick={() => void act("restore")}>
        <T>Restore hold</T>
      </Button>
    );
  }
  const runNow = hold.usageHoldOverride ? (
    <Menu>
      <Tooltip>
        <TooltipTrigger
          render={
            <MenuTrigger disabled={disabled} render={<Button size="xs" variant="ghost" />}>
              <T>Run now</T>
            </MenuTrigger>
          }
        />
        <TooltipPopup side="top">
          <T>Running now can hit the account’s usage limit.</T>
        </TooltipPopup>
      </Tooltip>
      <MenuPopup {...composerFloatingLayerProps} side="top" align="end" width="content">
        <MenuItem onClick={() => void act("release")}>
          {gt("Run for {minutes} minutes", { minutes: DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES })}
        </MenuItem>
        {!hold.resetUnknown && Date.parse(hold.resetAt) > now ? (
          <MenuItem onClick={() => void act("release", { untilReset: true })}>
            {gt("Until reset")}
          </MenuItem>
        ) : null}
      </MenuPopup>
    </Menu>
  ) : (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button size="xs" variant="ghost" disabled={disabled} onClick={() => void act("release")}>
            <T>Run now</T>
          </Button>
        }
      />
      <TooltipPopup side="top">
        <T>Running now can hit the account’s usage limit.</T>
      </TooltipPopup>
    </Tooltip>
  );
  if (hold.kind === "pin" || hold.protectedReserve || hold.reason === "short_cap") {
    const canSwitch = hasHoldAccountChoice(accounts, hold.account);
    const canFallback =
      !hold.usageHoldOverride &&
      shell !== null &&
      !accounts?.owner &&
      hold.waitingForAccount &&
      !hold.reason &&
      !hold.protectedReserve &&
      hasHoldAccountAlternative(accounts, hold.account, shell.modelSelection.model, now);
    return (
      <>
        {hold.kind !== "pin" || hold.usageHoldOverride ? runNow : null}
        {canSwitch ? (
          <Button size="xs" variant="ghost" disabled={disabled} onClick={chooseAccount}>
            <T>Switch account…</T>
          </Button>
        ) : null}
        {canFallback ? (
          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  size="xs"
                  variant="ghost"
                  disabled={disabled}
                  onClick={() => void act("stop_waiting")}
                >
                  <T>Allow fallback</T>
                </Button>
              }
            />
            <TooltipPopup side="top">
              <T>
                Temporarily lets the router use another account. Switching accounts writes the
                context to a new cache.
              </T>
            </TooltipPopup>
          </Tooltip>
        ) : null}
        {!canSwitch && !hold.resetUnknown ? (
          <Button size="xs" variant="ghost" disabled={disabled} onClick={() => void act("pause")}>
            <T>Pause until reset</T>
          </Button>
        ) : null}
        {hold.resetUnknown ? null : (
          <Menu>
            <MenuTrigger
              disabled={disabled}
              render={
                <Button size="icon-xs" variant="ghost" aria-label={gt("More stall actions")} />
              }
            >
              <EllipsisIcon />
            </MenuTrigger>
            <MenuPopup {...composerFloatingLayerProps} side="top" align="end" width="content">
              <MenuItem onClick={() => void toggleSnooze()}>
                {snoozed ? gt("Wake now") : gt("Snooze until reset")}
              </MenuItem>
              {canSwitch ? (
                <MenuItem onClick={() => void act("pause")}>
                  <T>Pause until reset</T>
                </MenuItem>
              ) : null}
            </MenuPopup>
          </Menu>
        )}
      </>
    );
  }
  return (
    <>
      {runNow}
      <Tooltip>
        <TooltipTrigger
          render={
            <Button
              size="xs"
              variant="ghost"
              disabled={disabled}
              onClick={() => (accounts?.owner ? chooseAccount() : void act("switch"))}
            >
              <T>Switch account</T>
            </Button>
          }
        />
        <TooltipPopup side="top">
          <T>
            Moves this thread to another account. Its context is written to that account's cache
            once (cold cache write). A conversation bound to its account also drops its earlier
            thinking.
          </T>
        </TooltipPopup>
      </Tooltip>
      <Menu>
        <MenuTrigger
          disabled={disabled}
          render={<Button size="icon-xs" variant="ghost" aria-label={gt("More stall actions")} />}
        >
          <EllipsisIcon />
        </MenuTrigger>
        <MenuPopup {...composerFloatingLayerProps} side="top" align="end" width="content">
          {accounts ? (
            <MenuItem onClick={chooseAccount}>
              <T>Choose account…</T>
            </MenuItem>
          ) : null}
          <MenuItem onClick={() => void act("compact")}>
            {compactionNote ? (
              <span className="flex flex-col">
                <span>
                  <T>Compact</T>
                </span>
                <span className="text-xs text-muted-foreground">{compactionNote}</span>
              </span>
            ) : (
              gt("Compact")
            )}
          </MenuItem>
          <MenuItem onClick={() => void toggleSnooze()}>
            {snoozed ? gt("Wake now") : gt("Snooze until reset")}
          </MenuItem>
          <MenuItem onClick={() => void act("pause")}>
            <T>Pause until reset</T>
          </MenuItem>
        </MenuPopup>
      </Menu>
    </>
  );
}
