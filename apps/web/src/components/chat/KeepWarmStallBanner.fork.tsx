import { m, type MessageResolver } from "~/i18n/messages";
import { msg, useGT, T } from "gt-react";
import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  keepWarmHoldActions,
  keepWarmHoldCopy,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import {
  DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES,
  type ClaudeKeepWarmAction,
  type ClaudeKeepWarmActionInput,
  type ClaudeKeepWarmHold,
  type EnvironmentId,
  type ThreadId,
  type UsageLimitSourceAccount,
} from "@t3tools/contracts";
import { type TimestampFormat } from "@t3tools/contracts/settings";
import { EllipsisIcon, HourglassIcon, SnowflakeIcon } from "lucide-react";
import { useState } from "react";

import { useThreadActions } from "../../hooks/useThreadActions";
import { useNowMinute } from "../../hooks/useNowMinute";
import { useQuietThreadShell } from "../../state/entities";
import { orchestrationEnvironment } from "../../state/orchestration";
import { serverEnvironment } from "../../state/server";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { Button } from "../ui/button";
import {
  Menu,
  MenuItem,
  MenuPopup,
  MenuSub,
  MenuSubPopup,
  MenuSubTrigger,
  MenuTrigger,
} from "../ui/menu";
import { toastManager } from "../ui/toast";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import { composerFloatingLayerProps } from "./composerEventScope";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import { accountLabel, openThreadAccountPicker } from "./threadAccountChoice.fork";
import { useThreadAccountState } from "./ThreadAccountPicker.fork";
import {
  accountSendGuard,
  confirmAccountForSend,
  useCompactionAccountNote,
} from "./threadAccountSendGuard.fork";

type StallProps = {
  environmentId: EnvironmentId;
  threadId: ThreadId;
  hold: ClaudeKeepWarmHold;
  snoozedUntil: string | null;
  timestampFormat: TimestampFormat;
  /** The conversation's context size, null when unknown. */
  contextTokens: number | null;
  /** The held run is itself a compaction. */
  heldCompaction: boolean;
};

/**
 * Fork: the quota router holds this Claude turn's requests, to keep its prompt cache warm,
 * because the thread's pin waits for its account, or because its account hit a short-session cap.
 */
export function keepWarmStallBannerItem(
  props: StallProps,
  resolve: MessageResolver = m,
): ComposerBannerStackItem {
  const { hold, timestampFormat } = props;
  const { title, description } = keepWarmHoldCopy(
    hold,
    (iso) => formatUpcomingTimestamp(iso, timestampFormat),
    resolve,
  );
  const warm = hold.kind !== "pin" && !hold.protectedReserve && hold.reason === undefined;
  return {
    id: `keep-warm-stall:${props.threadId}`,
    variant: hold.released ? "info" : "warning",
    icon: hold.released || warm ? <SnowflakeIcon /> : <HourglassIcon />,
    title,
    description,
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
  allow_fallback: msg("Could not allow fallback"),
};

function StallActions({
  environmentId,
  threadId,
  hold,
  snoozedUntil,
  contextTokens,
  heldCompaction,
}: StallProps) {
  const gt = useGT();
  const now = Date.parse(`${useNowMinute()}:00Z`);
  const runAction = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAction, {
    reportFailure: false,
  });
  const permitted = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const interruptTurn = useAtomCommand(threadEnvironment.interruptTurn, { reportFailure: false });
  const setAccount = useAtomCommand(serverEnvironment.setThreadAccount, { reportFailure: false });
  const canSetAccount = useAtomValue(
    serverEnvironment.setThreadAccount.permissionAtom(environmentId),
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
    const result = await runAction({
      environmentId,
      input: { threadId, action, ...timing, reportPinWarning: true },
    });
    setPending(false);
    if (result._tag === "Failure") {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: m(ACTION_FAILURES[action]),
        description: cause instanceof Error ? cause.message : m(msg("An error occurred.")),
      });
    } else if (result.value === "pin-may-linger") {
      toastManager.add({
        type: "warning",
        title: gt`The thread’s choice was saved, but the router has not confirmed it yet. Requests already running may still use the previous account until the next turn.`,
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
        title: snoozed ? gt`Could not wake thread` : gt`Could not snooze thread`,
        description: cause instanceof Error ? cause.message : gt`An error occurred.`,
      });
    }
  }

  async function compactAndSwitch(account: UsageLimitSourceAccount) {
    if (account.routerAlias === undefined) return;
    setPending(true);
    const result = await setAccount({
      environmentId,
      input: {
        threadId,
        account: account.routerAlias,
        compactFirst: true,
        requireCompaction: true,
      },
    });
    setPending(false);
    if (result._tag === "Failure") {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: gt`Could not switch accounts`,
        description: cause instanceof Error ? cause.message : gt`An error occurred.`,
      });
      return;
    }
    accountSendGuard.noteOwnChange(scopedThreadKey(threadRef));
    toastManager.add({
      type: "info",
      title: gt`Compacting first`,
      description: gt`The thread switches to ${{ account: accountLabel(account) }} on its next turn after the compaction. If the compaction is skipped, it still switches, with its full context.`,
    });
  }

  async function stopTurn() {
    setPending(true);
    const result = await interruptTurn({ environmentId, input: { threadId } });
    setPending(false);
    if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: gt`Failed to interrupt the current turn.`,
        description: cause instanceof Error ? cause.message : gt`An error occurred.`,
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
  const actions = keepWarmHoldActions({
    hold,
    accounts,
    model: shell?.modelSelection.model ?? null,
    now,
    contextTokens,
    heldCompaction,
  });
  const compactTargets = canSetAccount ? actions.compactAndSwitch : [];
  const pinLike = hold.kind === "pin" || hold.protectedReserve || hold.reason === "short_cap";
  // A pin hold keeps Pause on the banner unless an account switch takes the spot.
  const pauseInMenu = actions.pause && (!pinLike || actions.switchAccount !== null);
  const runNow =
    actions.runNow?.kind === "override" ? (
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
            {gt`Run for ${{ minutes: DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES }} minutes`}
          </MenuItem>
          {actions.runNow.untilReset ? (
            <MenuItem onClick={() => void act("release", { untilReset: true })}>
              {gt`Until reset`}
            </MenuItem>
          ) : null}
        </MenuPopup>
      </Menu>
    ) : actions.runNow?.kind === "until_reset" ? (
      <Tooltip>
        <TooltipTrigger
          render={
            <Button
              size="xs"
              variant="ghost"
              disabled={disabled}
              onClick={() => void act("release")}
            >
              <T>Run until reset</T>
            </Button>
          }
        />
        <TooltipPopup side="top">
          <T>Running now can hit the account’s usage limit.</T>
        </TooltipPopup>
      </Tooltip>
    ) : null;
  return (
    <>
      {runNow}
      {actions.switchAccount === "picker" ? (
        <Button size="xs" variant="ghost" disabled={disabled} onClick={chooseAccount}>
          <T>Switch account…</T>
        </Button>
      ) : actions.switchAccount === "router" ? (
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                size="xs"
                variant="ghost"
                disabled={disabled}
                onClick={() => void act("switch")}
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
      ) : null}
      {actions.allowFallback ? (
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                size="xs"
                variant="ghost"
                disabled={disabled}
                // `stop_waiting` is the name older servers accept.
                onClick={() => void act("stop_waiting")}
              >
                <T>Allow fallback until reset</T>
              </Button>
            }
          />
          <TooltipPopup side="top">
            <T>
              Lets the router use another account until this account resets (for an hour when the
              reset is unknown), then the thread waits for it again. Switching accounts writes the
              context to a new cache.
            </T>
          </TooltipPopup>
        </Tooltip>
      ) : null}
      {actions.pause && !pauseInMenu ? (
        <Button size="xs" variant="ghost" disabled={disabled} onClick={() => void act("pause")}>
          <T>Pause until reset</T>
        </Button>
      ) : null}
      {actions.stopTurn ? (
        <Button size="xs" variant="ghost" disabled={disabled} onClick={() => void stopTurn()}>
          <T>Stop turn</T>
        </Button>
      ) : null}
      {actions.snooze ||
      pauseInMenu ||
      actions.compact ||
      actions.chooseAccount ||
      compactTargets.length > 0 ? (
        <Menu>
          <MenuTrigger
            disabled={disabled}
            render={<Button size="icon-xs" variant="ghost" aria-label={gt`More stall actions`} />}
          >
            <EllipsisIcon />
          </MenuTrigger>
          <MenuPopup {...composerFloatingLayerProps} side="top" align="end" width="content">
            {actions.chooseAccount ? (
              <MenuItem onClick={chooseAccount}>
                <T>Choose account…</T>
              </MenuItem>
            ) : null}
            {actions.compact ? (
              <MenuItem onClick={() => void act("compact")}>
                {compactionNote ? (
                  <span className="flex flex-col">
                    <span>
                      <T>Compact</T>
                    </span>
                    <span className="text-xs text-muted-foreground">{compactionNote}</span>
                  </span>
                ) : (
                  gt`Compact`
                )}
              </MenuItem>
            ) : null}
            {compactTargets.length > 0 ? (
              <MenuSub>
                <MenuSubTrigger>
                  <span className="flex flex-col">
                    <span>
                      <T>Compact and switch</T>
                    </span>
                    <span className="text-xs text-muted-foreground">
                      <T>Compacts on the warm account, so the new one writes only the summary.</T>
                    </span>
                  </span>
                </MenuSubTrigger>
                <MenuSubPopup>
                  {compactTargets.map((account) => (
                    <MenuItem key={account.id} onClick={() => void compactAndSwitch(account)}>
                      {accountLabel(account)}
                    </MenuItem>
                  ))}
                </MenuSubPopup>
              </MenuSub>
            ) : null}
            {actions.snooze ? (
              <MenuItem onClick={() => void toggleSnooze()}>
                {snoozed ? gt`Wake now` : gt`Snooze until reset`}
              </MenuItem>
            ) : null}
            {pauseInMenu ? (
              <MenuItem onClick={() => void act("pause")}>
                <T>Pause until reset</T>
              </MenuItem>
            ) : null}
          </MenuPopup>
        </Menu>
      ) : null}
    </>
  );
}
