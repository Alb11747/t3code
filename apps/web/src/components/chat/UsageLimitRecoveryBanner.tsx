import { mSource, useMessages, T, msg, useGT } from "gt-react";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import type { MessageResolver } from "~/i18n/messages";
import type { RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2LimitRecovery,
  OrchestrationV2LimitRecoveryUpdate,
  CodexUsageHold,
} from "@t3tools/contracts/orchestrationV2";
import { type TimestampFormat } from "@t3tools/contracts/settings";
import { deadlineStore } from "@t3tools/client-runtime/clock";
import { limitRecoveryOwnsSnooze } from "@t3tools/client-runtime/state/thread-execution";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
} from "@t3tools/shared/usageLimits";
import { GaugeIcon } from "lucide-react";
import { useState, type ReactNode } from "react";
import { useDeadlinePassed } from "../../hooks/useDeadline";
import { OpenAI } from "../Icons";
import { ChatGptUsageButton } from "../settings/ChatGptUsageButton";
import { Button, InlineButton } from "../ui/button";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { toastManager } from "../ui/toast";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import { copyAdminRequest } from "./ThreadErrorBanner";

type RecoveryProps = {
  runId: RunId;
  errorCode: string | null;
  resetAt: string | null;
  isRetry: boolean;
  stoppedAt: string;
  settled: boolean;
  requestPending: boolean;
  snoozedUntil: string | null;
  recovery: OrchestrationV2LimitRecovery | null;
  timestampFormat: TimestampFormat;
  resetPassed?: boolean;
  displayPassed?: boolean;
  onChange: (recovery: OrchestrationV2LimitRecoveryUpdate) => Promise<void>;
  onUseCredits?: (() => Promise<void>) | undefined;
  /** Fork: continues the run where the composer now points, away from the limited provider. */
  continuation?:
    | { readonly name: string; readonly disabled: boolean; readonly run: () => void }
    | undefined;
  returnError?: boolean;
  /** Fork: Run now for a turn the quota router refused by its own policy. */
  runNow?: ReactNode;
};

export function codexUsageHoldBannerItem(
  hold: CodexUsageHold,
  timestampFormat: TimestampFormat,
  onUseCredits: (() => Promise<void>) | null,
  resolve: MessageResolver,
  onResume: (() => Promise<void>) | null = null,
): ComposerBannerStackItem {
  const reset =
    hold.resetAt === null
      ? null
      : formatUpcomingTimestamp(hold.resetAt, timestampFormat, undefined, undefined, resolve);
  return {
    id: "codex-usage-hold",
    group: "environment",
    variant: "warning",
    icon: <GaugeIcon />,
    title:
      hold.reason === "paused"
        ? resolve(msg("Codex is paused"))
        : resolve(msg("Waiting for Codex quota")),
    description:
      hold.reason === "paused"
        ? resolve(msg("This run will start when Codex resumes."))
        : reset === null
          ? resolve(msg("This run will start when quota is available."))
          : resolve(msg`Reported reset ${{ time: reset }}`),
    actions:
      hold.reason === "paused" && onResume !== null ? (
        <CodexHoldButton action="resume" run={onResume} resolve={resolve} />
      ) : hold.reason === "usage-limit" && onUseCredits !== null ? (
        <CodexHoldButton action="use-credits" run={onUseCredits} resolve={resolve} />
      ) : null,
  };
}

function CodexHoldButton(props: {
  readonly action: "resume" | "use-credits";
  readonly run: () => Promise<void>;
  readonly resolve: MessageResolver;
}) {
  const [pending, setPending] = useState(false);
  const resume = props.action === "resume";
  async function performAction() {
    setPending(true);
    try {
      await props.run();
    } catch (cause) {
      toastManager.add({
        type: "error",
        title: props.resolve(resume ? msg("Could not resume Codex") : msg("Could not use credits")),
        description:
          thrownErrorMessage(cause, props.resolve) ?? props.resolve(msg("An error occurred.")),
      });
    }
    setPending(false);
  }
  return (
    <Button size="xs" variant="ghost" disabled={pending} onClick={() => void performAction()}>
      {props.resolve(resume ? msg("Resume Codex everywhere") : msg("Use credits for this run"))}
    </Button>
  );
}

function parseEpochMs(isoDate: string | null): number | null {
  if (isoDate === null) return null;
  const parsed = Date.parse(isoDate);
  return Number.isFinite(parsed) ? parsed : null;
}

function limitRecoveryScheduleState(
  props: Pick<
    RecoveryProps,
    "runId" | "resetAt" | "stoppedAt" | "settled" | "requestPending" | "recovery" | "snoozedUntil"
  >,
) {
  // The server refuses recovery changes while a request is pending.
  const canSchedule =
    !props.settled &&
    !props.requestPending &&
    props.resetAt !== null &&
    Date.parse(props.resetAt) > Date.parse(props.stoppedAt);
  const recovery =
    props.recovery?.runId === props.runId && props.recovery.resetAt === props.resetAt
      ? props.recovery
      : null;
  const nextCheckAt = recovery?.nextCheckAt ?? props.resetAt;
  const resumes = canSchedule && recovery?.autoResume === true;
  const displayAt =
    resumes &&
    nextCheckAt !== null &&
    props.snoozedUntil &&
    Date.parse(props.snoozedUntil) > Date.parse(nextCheckAt)
      ? props.snoozedUntil
      : nextCheckAt;
  return { canSchedule, resumes, displayAt, nextCheckAt, recovery };
}

export function useUsageLimitRecoveryBannerItem(
  props: RecoveryProps | null,
  providedResolve?: MessageResolver,
): ComposerBannerStackItem | null {
  const currentMessages = useMessages();
  const resolve = providedResolve ?? currentMessages;
  const schedule = props === null ? null : limitRecoveryScheduleState(props);
  const resetPassed = useDeadlinePassed(parseEpochMs(schedule?.nextCheckAt ?? null));
  const displayPassed = useDeadlinePassed(parseEpochMs(schedule?.displayAt ?? null));
  if (props === null) return null;
  return usageLimitRecoveryBannerItem({ ...props, resetPassed, displayPassed }, resolve);
}

function usageLimitRecoveryBannerItem(
  props: RecoveryProps,
  resolve: MessageResolver = mSource,
): ComposerBannerStackItem {
  const { runId, errorCode, resetAt, timestampFormat } = props;
  const { canSchedule, resumes, displayAt, nextCheckAt, recovery } =
    limitRecoveryScheduleState(props);
  const resetAtMs = parseEpochMs(nextCheckAt);
  const displayAtMs = parseEpochMs(displayAt);
  const resetPassed = props.resetPassed ?? (resetAtMs !== null && resetAtMs <= Date.now());
  const displayPassed = props.displayPassed ?? (displayAtMs !== null && displayAtMs <= Date.now());
  const workspaceLimit = errorCode === CHATGPT_WORKSPACE_USAGE_LIMIT_CODE;
  const chatGptLimit = workspaceLimit || errorCode === CHATGPT_USAGE_LIMIT_CODE;
  const recoveryActions = canSchedule ? (
    <RecoveryActions key={`${runId}:${resetAt}`} {...props} recovery={recovery} />
  ) : null;
  const actions = (
    <>
      {props.continuation === undefined ? null : (
        <Button
          size="xs"
          variant="outline"
          disabled={props.continuation.disabled}
          onClick={props.continuation.run}
        >
          {resolve(msg`Continue on ${{ name: props.continuation.name }}`)}
        </Button>
      )}
      {canSchedule && !resetPassed ? props.runNow : null}
      {recoveryActions}
      {props.onUseCredits === undefined ? null : (
        <CodexHoldButton action="use-credits" run={props.onUseCredits} resolve={resolve} />
      )}
    </>
  );
  const resumesUpcoming = resumes && !displayPassed;
  const shownAt = resumesUpcoming ? displayAt : nextCheckAt;
  const formattedTime = shownAt
    ? formatUpcomingTimestamp(shownAt, timestampFormat, undefined, undefined, resolve)
    : null;
  const resetDescription =
    props.recovery?.runId === runId &&
    props.recovery.resetUnknown === true &&
    props.recovery.autoResume
      ? resolve(msg("This run will start when quota is available."))
      : props.isRetry && displayPassed
        ? resolve(msg("Waiting to retry"))
        : formattedTime !== null
          ? resumesUpcoming
            ? resolve(msg`Resumes ${{ time: formattedTime }}`)
            : resetPassed
              ? resolve(msg`Reset ${{ time: formattedTime }}`)
              : resolve(msg`Resets ${{ time: formattedTime }}`)
          : resolve(msg("Reset time unavailable; retry manually"));
  if (!chatGptLimit) {
    return {
      id: `usage-limit-recovery:${runId}`,
      variant: "warning",
      group: "environment",
      icon: <GaugeIcon />,
      title: resolve(msg("Usage limit reached")),
      description: resetDescription,
      actions,
    };
  }
  // OpenAI's partner guidelines specify this ChatGPT notice and its actions.
  return {
    id: `usage-limit-recovery:${runId}`,
    variant: "warning",
    group: "environment",
    icon: <OpenAI aria-hidden="true" />,
    title: resolve(msg("ChatGPT usage limit reached")),
    description: workspaceLimit
      ? resolve(
          msg("You've reached your workspace's limit for using your ChatGPT plan in other apps."),
        )
      : resetDescription,
    actions: (
      <>
        {workspaceLimit && props.isRetry && resumes ? (
          <span className="text-muted-foreground">{resetDescription}</span>
        ) : null}
        {actions}
        {workspaceLimit ? (
          <Button size="xs" variant="ghost" onClick={copyAdminRequest}>
            <T>Copy request for admin</T>
          </Button>
        ) : (
          <ChatGptUsageButton size="xs" variant="ghost" />
        )}
      </>
    ),
  };
}

function RecoveryActions({
  runId,
  resetAt,
  recovery,
  snoozedUntil,
  onChange,
  returnError,
}: RecoveryProps) {
  const m = useMessages();
  const gt = useGT();
  const [pendingAction, setPendingAction] = useState<"resume" | "snooze" | null>(null);
  const pending = pendingAction !== null;

  const scheduled = recovery?.autoResume === true;
  // The server leaves snoozedUntil in place after the timer wakes the thread,
  // so a snooze whose reset has passed is no longer active.
  const nextCheckAt = recovery?.nextCheckAt ?? resetAt;
  const resetPassed = useDeadlinePassed(parseEpochMs(nextCheckAt));
  const snoozed =
    limitRecoveryOwnsSnooze({ runId, resetAt, recovery, snoozedUntil }) && !resetPassed;
  async function toggle(action: "resume" | "snooze") {
    if (resetAt === null) return;
    const nextCheckMs = Date.parse(nextCheckAt ?? resetAt);
    if (action === "snooze" && !snoozed && nextCheckMs <= Date.now()) {
      toastManager.add({
        type: "error",
        title: m(msg("Could not snooze thread")),
        description: m(msg("The reset time has passed. Retry the thread manually.")),
      });
      // The deadline timer can lag after a throttled tab or sleep; disable now.
      deadlineStore(nextCheckMs).refresh();
      return;
    }
    setPendingAction(action);
    try {
      await onChange({
        runId,
        resetAt,
        ...(action === "resume" ? { autoResume: !scheduled } : { snooze: !snoozed }),
      });
    } catch (cause) {
      toastManager.add({
        type: "error",
        title:
          action === "resume"
            ? m(msg("Could not change auto-resume"))
            : m(msg("Could not snooze thread")),
        description: thrownErrorMessage(cause, m) ?? m(msg("An error occurred.")),
      });
    }
    setPendingAction(null);
  }
  // Inline errors would widen the actions column and crush the title.
  return (
    <span className="flex flex-wrap items-center gap-x-3 gap-y-1 px-1">
      {returnError ? null : (
        <InlineButton touchTarget="padded" disabled={pending} onClick={() => void toggle("resume")}>
          {pendingAction === "resume"
            ? gt`Saving...`
            : scheduled
              ? gt`Cancel auto-resume`
              : resetPassed
                ? gt`Resume now`
                : gt`Resume at reset`}
        </InlineButton>
      )}
      <InlineButton
        touchTarget="padded"
        disabled={pending || (!snoozed && resetPassed)}
        onClick={() => void toggle("snooze")}
      >
        {pendingAction === "snooze"
          ? gt`Saving...`
          : snoozed
            ? gt`Wake now`
            : gt`Snooze until reset`}
      </InlineButton>
    </span>
  );
}
