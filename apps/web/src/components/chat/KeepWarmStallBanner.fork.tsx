import { mSource as m } from "gt-react";
import { type MessageResolver } from "~/i18n/messages";
import { randomUUID } from "~/lib/utils";
import { msg, useGT, T } from "gt-react";
import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  keepWarmHoldActions,
  keepWarmHoldCopy,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import type { RunNowOptions } from "@t3tools/client-runtime/state/runNowOptions";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import {
  type ClaudeKeepWarmAction,
  type ClaudeKeepWarmHold,
  isHoldAccount,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";
import { type TimestampFormat } from "@t3tools/contracts/settings";
import { CirclePauseIcon, EllipsisIcon, PlayIcon } from "lucide-react";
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
import { ChangeRunNowControl, RunNowControl } from "./KeepWarmRunNow.fork";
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
  return {
    id: `keep-warm-stall:${props.threadId}`,
    variant: hold.released ? "info" : "warning",
    icon: hold.released ? <PlayIcon /> : <CirclePauseIcon />,
    title,
    description,
    // Not keyed by the reset: with none known it repeats the router's next check, and a new key each
    // minute closed the open Run now menu.
    actions: <StallActions {...props} />,
  };
}

const ACTION_FAILURES: Record<ClaudeKeepWarmAction, string> = {
  release: msg("Could not run now"),
  restore: msg("Could not turn Run now off"),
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
  timestampFormat,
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

  async function act(action: ClaudeKeepWarmAction, timing?: RunNowOptions) {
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
      input: {
        threadId,
        action,
        ...timing,
        ...(action === "release" ? { requestId: randomUUID() } : {}),
        reportPinWarning: true,
        reportBackgroundWork: true,
      },
    });
    setPending(false);
    if (result._tag === "Failure") {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title:
          action === "release" && (hold.released || hold.activeRelease)
            ? gt`Could not change Run now`
            : m(ACTION_FAILURES[action]),
        description: cause instanceof Error ? cause.message : m(msg("An error occurred.")),
      });
    } else if (result.value === "pin-may-linger") {
      toastManager.add({
        type: "warning",
        title: gt`The thread’s choice was updated. The previous account pin may still be active on the router.`,
      });
    } else if (typeof result.value === "object") {
      toastManager.add({
        type: "info",
        title: gt`The account changes when background work ends`,
        description: gt`The new account needs a new Claude process. New messages wait, because starting it now would stop: ${{ work: result.value.waitsForBackgroundWork.join(", ") }}`,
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
      description: gt`The thread switches to ${{ account: accountLabel(account) }} on its next turn after the compaction. If the compaction is skipped, it stays on its account.`,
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
  const turnOff = (
    <Button size="xs" variant="outline" disabled={disabled} onClick={() => void act("restore")}>
      <T>Turn off</T>
    </Button>
  );
  const actions = keepWarmHoldActions({
    hold,
    accounts,
    model: shell?.modelSelection.model ?? null,
    now,
    contextTokens,
    heldCompaction,
  });
  const runNowOptions = {
    account: accounts?.accounts.find((account) => isHoldAccount(account, hold.account)),
    accountCount: accounts?.accounts.length ?? 0,
    timestampFormat,
    disabled,
    onRun: (options: RunNowOptions) => void act("release", options),
  };
  const runNowIsOn = (
    <>
      {actions.changeRunNow ? <ChangeRunNowControl {...runNowOptions} hold={hold} /> : null}
      {turnOff}
    </>
  );
  if (hold.released) return runNowIsOn;
  const compactTargets = canSetAccount ? actions.compactAndSwitch : [];
  // A cold hold keeps Pause on the banner unless an account switch takes the spot.
  const pauseInMenu = actions.pause && (actions.compact || actions.switchAccount);
  const runNow = hold.activeRelease ? (
    runNowIsOn
  ) : actions.runNow === null ? null : (
    <RunNowControl {...runNowOptions} runNow={actions.runNow} hold={hold} />
  );
  return (
    <>
      {runNow}
      {actions.switchAccount ? (
        <Button size="xs" variant="ghost" disabled={disabled} onClick={chooseAccount}>
          <T>Switch account…</T>
        </Button>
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
      {actions.snooze || pauseInMenu || actions.compact || compactTargets.length > 0 ? (
        <Menu>
          <MenuTrigger
            disabled={disabled}
            render={<Button size="icon-xs" variant="ghost" aria-label={gt`More stall actions`} />}
          >
            <EllipsisIcon />
          </MenuTrigger>
          <MenuPopup {...composerFloatingLayerProps} side="top" align="end" width="content">
            {actions.compact ? (
              <MenuItem onClick={() => void act("compact")}>
                <ItemText
                  title={gt`Compact`}
                  detail={compactionNote ?? gt`Shrinks the conversation, then continues it.`}
                />
              </MenuItem>
            ) : null}
            {compactTargets.length > 0 ? (
              <MenuSub>
                <MenuSubTrigger>
                  <ItemText
                    title={gt`Compact and switch`}
                    detail={gt`Compacts on the warm account, so the new one writes only the summary.`}
                  />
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
                <ItemText
                  title={snoozed ? gt`Wake now` : gt`Snooze until reset`}
                  detail={
                    snoozed
                      ? gt`Shows the thread again. The turn keeps waiting.`
                      : gt`Hides the thread until then. The turn keeps waiting.`
                  }
                />
              </MenuItem>
            ) : null}
            {pauseInMenu ? (
              <MenuItem onClick={() => void act("pause")}>
                <ItemText
                  title={gt`Pause until reset`}
                  detail={
                    hold.kind === "pin"
                      ? gt`Ends the turn and resumes it then.`
                      : gt`Ends the turn and resumes it then. Its cache can go cold.`
                  }
                />
              </MenuItem>
            ) : null}
          </MenuPopup>
        </Menu>
      ) : null}
    </>
  );
}

function ItemText(props: { readonly title: string; readonly detail: string }) {
  return (
    <span className="flex max-w-72 flex-col whitespace-normal">
      <span>{props.title}</span>
      <span className="text-xs text-muted-foreground">{props.detail}</span>
    </span>
  );
}
