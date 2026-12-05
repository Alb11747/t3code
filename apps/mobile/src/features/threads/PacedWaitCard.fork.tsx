import { useGT, useMessages } from "gt-react-native";
import {
  pacedWaitAccount,
  pacedWaitRunId,
  threadPacedWait,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  AuthOrchestrationOperateScope,
  type EnvironmentId,
  type ScopedThreadRef,
  type ThreadAccountState,
} from "@t3tools/contracts";
import { AsyncResult } from "effect/reactivity";
import { useState } from "react";
import { View } from "react-native";

import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { useNowMinuteMs } from "../../lib/clock";
import { formatUpcomingTime } from "../../lib/upcomingTime.fork";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { useQuietThreadStructure } from "../../state/use-thread-detail";

/**
 * Fork: a paced Codex thread whose next turn waits while its account is ahead of pace. Claude
 * threads are paced by the router, which the keep-warm stall card shows instead.
 */
export function PacedWaitCard({
  thread,
  threadRef,
  environmentId,
}: {
  thread: EnvironmentThreadShell;
  threadRef: ScopedThreadRef | null;
  environmentId: EnvironmentId;
}) {
  const waiting = thread.pacedUntil != null && threadPacedWait(thread);
  return waiting ? (
    <PacedWaitCardBody
      thread={thread}
      threadRef={threadRef}
      environmentId={environmentId}
      pacedUntil={thread.pacedUntil!}
    />
  ) : null;
}

function PacedWaitCardBody({
  thread,
  threadRef,
  environmentId,
  pacedUntil,
}: {
  thread: EnvironmentThreadShell;
  threadRef: ScopedThreadRef | null;
  environmentId: EnvironmentId;
  pacedUntil: string;
}) {
  const gt = useGT();
  const messages = useMessages();
  const now = useNowMinuteMs();
  const projection = useQuietThreadStructure(threadRef)?.projection;
  const accounts = useEnvironmentQuery<ThreadAccountState, unknown>(
    serverEnvironment.threadAccountState({
      environmentId,
      input: { threadId: thread.id, modelSelection: thread.modelSelection },
    }),
  ).data;
  const resume = useAtomCommand(threadEnvironment.resumeThreadQueue, { reportFailure: false });
  const updateMetadata = useAtomCommand(threadEnvironment.updateMetadata, {
    reportFailure: false,
  });
  const permitted = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const runId = projection ? pacedWaitRunId(projection) : null;
  const account = pacedWaitAccount(thread, accounts ?? undefined) ?? gt`The account`;

  async function run(
    perform: () => Promise<AsyncResult.AsyncResult<unknown, unknown>>,
    failure: string,
  ) {
    setPending(true);
    setError(null);
    const result = await perform();
    setPending(false);
    if (AsyncResult.isFailure(result)) {
      const cause = squashAtomCommandFailure(result);
      setError(cause instanceof Error ? cause.message : failure);
    }
  }

  const disabled = pending || !permitted;
  return (
    <View className="mx-3 mb-2 gap-2 rounded-xl border border-warning-foreground/25 bg-screen p-3">
      <Text className="text-sm font-t3-medium text-warning-foreground">
        {gt`Paced: ${{ account }} is ahead of pace until ${{ time: formatUpcomingTime(pacedUntil, now, messages) }}`}
      </Text>
      <View className="flex-row flex-wrap gap-2">
        {runId === null ? null : (
          <Button
            label={gt`Run now`}
            tone="secondary"
            disabled={disabled}
            // Starting one queued run is the user's override of the pacing hold.
            onPress={() =>
              void run(
                () => resume({ environmentId, input: { threadId: thread.id, runId } }),
                gt`Could not run now`,
              )
            }
          />
        )}
        <Button
          label={gt`Stop pacing`}
          tone="secondary"
          disabled={disabled}
          onPress={() =>
            void run(
              () => updateMetadata({ environmentId, input: { threadId: thread.id, paced: null } }),
              gt`Failed to update pacing`,
            )
          }
        />
      </View>
      {error ? (
        <Text accessibilityRole="alert" className="text-sm text-destructive">
          {error}
        </Text>
      ) : null}
    </View>
  );
}
