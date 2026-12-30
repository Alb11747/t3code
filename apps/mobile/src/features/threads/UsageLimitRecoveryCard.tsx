import { useAtomValue } from "@effect/atom-react";
import {
  makeRunRefusedNow,
  refusedTurnRelease,
} from "@t3tools/client-runtime/state/limitContinuation";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  limitRecoveryOwnsSnooze,
  threadLimitNoticeResetAt,
} from "@t3tools/client-runtime/state/thread-execution";
import { type EnvironmentId, MessageId, type RunId } from "@t3tools/contracts/baseSchemas";
import { AuthOrchestrationOperateScope, AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_USAGE_URL,
  CHATGPT_WORKSPACE_ADMIN_REQUEST,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
} from "@t3tools/shared/usageLimits";
import * as Clipboard from "expo-clipboard";
import { useMessages, T, useGT } from "gt-react-native";

import { useState } from "react";
import { Pressable, View } from "react-native";
import { tryOpenExternalUrl } from "../../lib/openExternalUrl";
import { ProviderIcon } from "../../components/ProviderIcon";
import { AppText as Text } from "../../components/ui/AppText";
import { useDeadlinePassed, useNowAfter } from "../../lib/clock";
import { notifyClipboardWriteStart } from "../../lib/clipboardWriteObserver";
import { uuidv4 } from "../../lib/uuid";
import { orchestrationEnvironment } from "../../state/orchestration";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { useEnvironmentScope } from "../../state/session";
import { serverEnvironment } from "../../state/server";

export function UsageLimitRecoveryCard({
  thread,
  environmentId,
  canUseCodexCredits,
  continuation,
}: {
  thread: EnvironmentThreadShell;
  environmentId: EnvironmentId;
  canUseCodexCredits?: boolean;
  /** Fork: continues the stopped run on the model picked from another provider or account. */
  continuation?: { readonly name: string; readonly run: () => Promise<void> } | null;
}) {
  const m = useMessages();
  const gt = useGT();
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const canWriteSettings = useEnvironmentScope(environmentId, AuthSettingsWriteScope);
  const updateSettings = useAtomCommand(serverEnvironment.updateSettings, { reportFailure: false });
  const updateMetadata = useAtomCommand(threadEnvironment.updateMetadata);
  const startTurn = useAtomCommand(threadEnvironment.startTurn);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const runId = thread.latestRun?.runId;
  const recovery = thread.limitRecovery;
  const nowMs = useNowAfter(thread.snoozedUntil ? Date.parse(thread.snoozedUntil) : null);
  const resetAt = threadLimitNoticeResetAt(thread, nowMs);
  const canSchedule =
    thread.settledOverride !== "settled" &&
    resetAt !== null &&
    Date.parse(resetAt) >
      Date.parse(
        thread.latestRun?.completedAt ?? thread.latestRun?.requestedAt ?? thread.updatedAt,
      );
  const canRelease = useAtomValue(
    orchestrationEnvironment.claudeKeepWarmAction.permissionAtom(environmentId),
  );
  const release = useAtomCommand(orchestrationEnvironment.claudeKeepWarmAction, {
    reportFailure: false,
  });
  const [runNow] = useState(makeRunRefusedNow);
  const [releasedRun, setReleasedRun] = useState<RunId | null>(null);
  const releasing = releasedRun === runId;
  const refused = canSchedule ? refusedTurnRelease(thread, resetAt, canRelease) : null;
  const releaseExpired = useDeadlinePassed(refused?.resetMs ?? null);
  const waitingForQuota =
    recovery?.runId === runId && recovery?.resetUnknown === true && recovery.autoResume;
  const scheduled =
    recovery?.runId === runId && recovery?.resetAt === resetAt && recovery?.autoResume;
  const nextCheckAt =
    recovery?.runId === runId && recovery?.resetAt === resetAt
      ? (recovery?.nextCheckAt ?? resetAt)
      : resetAt;
  const resetPassed = useDeadlinePassed(nextCheckAt === null ? null : Date.parse(nextCheckAt));
  const displayAt =
    canSchedule &&
    scheduled &&
    nextCheckAt &&
    thread.snoozedUntil &&
    Date.parse(thread.snoozedUntil) > Date.parse(nextCheckAt)
      ? thread.snoozedUntil
      : nextCheckAt;
  const displayPassed = useDeadlinePassed(displayAt === null ? null : Date.parse(displayAt));
  const [copied, setCopied] = useState(false);
  const [actionPending, setActionPending] = useState(false);
  const code = thread.runtime?.lastErrorCode;
  // OpenAI's partner guidelines specify the ChatGPT notice and its action.
  const workspaceLimit = code === CHATGPT_WORKSPACE_USAGE_LIMIT_CODE;
  const chatGptLimit = workspaceLimit || code === CHATGPT_USAGE_LIMIT_CODE;
  const hold = thread.source.codexUsageHold;
  if (hold != null) {
    const activeRunId = thread.source.activeRunId;
    return (
      <View className="gap-1 rounded-xl bg-warning/10 px-3 py-2">
        <Text className="text-sm font-t3-medium text-warning-foreground">
          {hold.reason === "paused" ? gt`Codex is paused` : gt`Waiting for Codex quota`}
        </Text>
        <Text className="text-sm text-foreground-muted">
          {hold.reason === "paused"
            ? gt`This run will start when Codex resumes.`
            : hold.resetAt === null
              ? gt`This run will start when quota is available.`
              : gt`Reported reset ${{ time: new Date(hold.resetAt).toLocaleString() }}`}
        </Text>
        {hold.reason === "paused" && canWriteSettings ? (
          <RecoveryAction
            label={gt`Resume Codex everywhere`}
            disabled={actionPending}
            onPress={async () => {
              setActionPending(true);
              setError(null);
              const result = await updateSettings({
                environmentId,
                input: { patch: { codexPaused: false } },
              });
              if (AsyncResult.isFailure(result)) {
                setError(
                  errorDisplayMessage(squashAtomCommandFailure(result), m) ??
                    gt`Could not resume Codex`,
                );
              }
              setActionPending(false);
            }}
          />
        ) : hold.reason === "usage-limit" &&
          activeRunId !== null &&
          canUseCodexCredits &&
          canOperate ? (
          <RecoveryAction
            label={gt`Use credits for this run`}
            disabled={actionPending}
            onPress={() => {
              setActionPending(true);
              setError(null);
              void updateMetadata({
                environmentId,
                input: { threadId: thread.id, allowCodexCreditsForRunId: activeRunId },
              })
                .then((result) => {
                  if (AsyncResult.isFailure(result)) {
                    setError(
                      errorDisplayMessage(squashAtomCommandFailure(result), m) ??
                        gt`Could not use credits`,
                    );
                  }
                })
                .finally(() => setActionPending(false));
            }}
          />
        ) : null}
        {error === null ? null : <Text className="text-sm text-error">{error}</Text>}
      </View>
    );
  }
  if (
    thread.runtime?.status !== "failed" ||
    // Older servers report ChatGPT sharing limits as provider errors.
    (thread.runtime.lastErrorClass !== "usage_limit" && !chatGptLimit) ||
    !runId
  )
    return null;
  const showsContinuation = continuation != null && canOperate;
  const resumes = canSchedule && scheduled;
  const resumesUpcoming = resumes && !displayPassed;
  const isRetry = resetAt !== (thread.runtime.usageLimitResetAt ?? null);
  const retryPending = displayPassed && isRetry;
  const shownAt = resumesUpcoming ? displayAt : nextCheckAt;
  const resetDate = shownAt
    ? new Date(shownAt).toLocaleString(undefined, {
        month: "short",
        day: "numeric",
        hour: "numeric",
        minute: "2-digit",
      })
    : null;
  const resetText = retryPending
    ? gt`Waiting to retry.`
    : resetDate === null
      ? null
      : resumesUpcoming
        ? gt`Resumes ${{ date: resetDate }}.`
        : resetPassed
          ? gt`Reset ${{ date: resetDate }}.`
          : gt`Resets ${{ date: resetDate }}.`;
  const snoozed =
    limitRecoveryOwnsSnooze({
      runId,
      resetAt,
      recovery,
      snoozedUntil: thread.snoozedUntil,
    }) && !resetPassed;
  async function toggle(action: "resume" | "snooze") {
    if (!resetAt || !runId || !canSchedule) return;
    if (action === "snooze" && !snoozed && Date.parse(nextCheckAt ?? resetAt) <= Date.now()) {
      setError(gt`The reset time has passed. Retry the thread manually.`);
      return;
    }
    setPending(true);
    setError(null);
    const result = await updateMetadata({
      environmentId,
      input: {
        threadId: thread.id,
        limitRecovery: {
          runId,
          resetAt,
          ...(action === "resume" ? { autoResume: !scheduled } : { snooze: !snoozed }),
        },
      },
    });
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(errorDisplayMessage(cause, m) ?? gt`Could not change limit recovery.`);
    }
  }
  const action = workspaceLimit
    ? {
        label: gt`Copy request for admin`,
        role: "button" as const,
        run: () => {
          setError(null);
          setCopied(false);
          setActionPending(true);
          notifyClipboardWriteStart();
          void Clipboard.setStringAsync(CHATGPT_WORKSPACE_ADMIN_REQUEST)
            .then(
              () => setCopied(true),
              () => setError(gt`Could not copy the request. Try again.`),
            )
            .finally(() => setActionPending(false));
        },
      }
    : {
        label: gt`Manage usage`,
        role: "link" as const,
        run: () => {
          setError(null);
          setActionPending(true);
          void tryOpenExternalUrl(CHATGPT_USAGE_URL)
            .then((opened) => {
              if (!opened)
                setError(gt`Could not open ChatGPT. Go to chatgpt.com → Settings → Usage.`);
            })
            .finally(() => setActionPending(false));
        },
      };
  return (
    <View
      accessibilityRole={chatGptLimit ? "alert" : undefined}
      className="mx-3 mb-2 flex-row gap-2 rounded-xl border border-warning-foreground/25 bg-screen p-3"
    >
      {chatGptLimit ? (
        <View className="pt-0.5">
          <ProviderIcon provider="codex" size={16} />
        </View>
      ) : null}
      <View className="min-w-0 flex-1 gap-1">
        {chatGptLimit ? (
          <Text className="text-sm font-t3-medium text-foreground">
            <T>ChatGPT usage limit reached</T>
          </Text>
        ) : null}
        <Text
          className={
            chatGptLimit ? "text-sm text-foreground-muted" : "text-sm text-warning-foreground"
          }
        >
          {workspaceLimit
            ? copied
              ? gt`Request copied. Send it to your workspace admin.`
              : gt`You've reached your workspace's limit for using your ChatGPT plan in other apps. Copy a request to ask your workspace admin for increased usage limits.`
            : waitingForQuota
              ? gt`This run will start when quota is available.`
              : chatGptLimit
                ? (resetText ?? gt`Review your usage settings in ChatGPT.`)
                : retryPending
                  ? gt`Usage limit reached. Waiting to retry.`
                  : resetDate !== null
                    ? resumesUpcoming
                      ? gt`Usage limit reached. Resumes ${{ date: resetDate }}.`
                      : resetPassed
                        ? gt`Usage limit reached. Reset ${{ date: resetDate }}.`
                        : gt`Usage limit reached. Resets ${{ date: resetDate }}.`
                    : gt`Usage limit reached. The provider did not report a reset time. Retry manually when your limit is available.`}
        </Text>
        {workspaceLimit && isRetry && resumes && resetText !== null ? (
          <Text className="text-sm text-foreground-muted">{resetText}</Text>
        ) : null}
        {chatGptLimit || canSchedule || (canUseCodexCredits && canOperate) || showsContinuation ? (
          // The margins cancel the 44pt touch height so the links sit 8pt under the text.
          <View className="-mb-3 -mt-2 flex-row flex-wrap gap-x-4">
            {refused && !releaseExpired ? (
              <RecoveryAction
                label={gt`Run now`}
                disabled={actionPending || pending || releasing}
                onPress={() =>
                  void runNow({
                    target: refused,
                    nowMs: Date.now(),
                    requestId: uuidv4,
                    release: (input) => release({ environmentId, input }),
                    setRun: setReleasedRun,
                    setError,
                    resolve: m,
                  })
                }
              />
            ) : null}
            {showsContinuation ? (
              <RecoveryAction
                label={gt`Continue on ${{ name: continuation.name }}`}
                disabled={actionPending || releasing}
                onPress={() => {
                  setActionPending(true);
                  void continuation.run().finally(() => setActionPending(false));
                }}
              />
            ) : null}
            {canUseCodexCredits && canOperate ? (
              <RecoveryAction
                label={gt`Use credits for this run`}
                disabled={actionPending}
                onPress={() => {
                  setActionPending(true);
                  setError(null);
                  void startTurn({
                    environmentId,
                    input: {
                      threadId: thread.id,
                      manualContinuationOfRunId: runId,
                      allowCodexCredits: true,
                      message: {
                        messageId: MessageId.make(uuidv4()),
                        role: "user",
                        text: "",
                        attachments: [],
                      },
                      runtimeMode: thread.runtimeMode,
                      interactionMode: thread.interactionMode,
                      dispatchMode: "start",
                    },
                  })
                    .then((result) => {
                      if (AsyncResult.isFailure(result)) {
                        setError(
                          errorDisplayMessage(squashAtomCommandFailure(result), m) ??
                            gt`Could not use credits`,
                        );
                      }
                    })
                    .finally(() => setActionPending(false));
                }}
              />
            ) : null}
            {chatGptLimit ? (
              <RecoveryAction
                label={action.label}
                role={action.role}
                disabled={actionPending}
                onPress={action.run}
              />
            ) : null}
            {canSchedule ? (
              <>
                {thread.source.codexQuotaWait === "return-error" ? null : (
                  <RecoveryAction
                    label={
                      scheduled
                        ? gt`Cancel auto-resume`
                        : resetPassed
                          ? gt`Resume now`
                          : gt`Resume at reset`
                    }
                    disabled={pending || releasing}
                    onPress={() => void toggle("resume")}
                  />
                )}
                <RecoveryAction
                  label={snoozed ? gt`Wake now` : gt`Snooze until reset`}
                  disabled={pending || releasing || (!snoozed && resetPassed)}
                  onPress={() => void toggle("snooze")}
                />
              </>
            ) : null}
          </View>
        ) : null}
        {error ? (
          <Text accessibilityRole="alert" className="text-sm text-danger-foreground">
            {error}
          </Text>
        ) : null}
      </View>
    </View>
  );
}

function RecoveryAction(props: {
  readonly label: string;
  readonly role?: "button" | "link";
  readonly disabled: boolean;
  readonly onPress: () => void;
}) {
  return (
    <Pressable
      accessibilityRole={props.role ?? "button"}
      accessibilityState={{ disabled: props.disabled }}
      disabled={props.disabled}
      hitSlop={{ left: 8, right: 8 }}
      onPress={props.onPress}
      className="min-h-11 justify-center active:opacity-70"
    >
      <Text
        className={
          props.disabled
            ? "text-sm font-t3-medium text-foreground-muted"
            : "text-sm font-t3-medium text-primary"
        }
      >
        {props.label}
      </Text>
    </Pressable>
  );
}
