import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { pacedWaitAccount, pacedWaitRunId } from "@t3tools/client-runtime/state/claudeKeepWarm";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import {
  AuthOrchestrationOperateScope,
  type EnvironmentId,
  type ThreadId,
} from "@t3tools/contracts";
import { type TimestampFormat } from "@t3tools/contracts/settings";
import { T, useGT } from "gt-react";
import { HourglassIcon } from "lucide-react";
import { useState } from "react";

import { useQuietThreadProjection, useQuietThreadShell } from "../../state/entities";
import { useEnvironmentScope } from "../../state/session";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { Button } from "../ui/button";
import { toastManager } from "../ui/toast";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import { useThreadAccountState } from "./ThreadAccountPicker.fork";

type PacedProps = {
  environmentId: EnvironmentId;
  threadId: ThreadId;
  pacedUntil: string;
  timestampFormat: TimestampFormat;
};

/**
 * Fork: a paced Codex thread whose next turn waits while its account is ahead of pace. Claude
 * threads are paced by the router, which shows its hold in the keep-warm stall banner instead.
 */
export function pacedWaitBannerItem(props: PacedProps): ComposerBannerStackItem {
  return {
    id: `paced-wait:${props.threadId}`,
    variant: "warning",
    icon: <HourglassIcon />,
    title: <PacedWaitTitle {...props} />,
    actions: <PacedWaitActions {...props} />,
  };
}

function PacedWaitTitle({ environmentId, threadId, pacedUntil, timestampFormat }: PacedProps) {
  const gt = useGT();
  const shell = useQuietThreadShell(scopeThreadRef(environmentId, threadId));
  const accounts = useThreadAccountState({
    environmentId,
    threadId,
    modelSelection: shell?.modelSelection ?? null,
  }).data;
  const account = (shell && pacedWaitAccount(shell, accounts)) ?? gt`The account`;
  return gt`Paced: ${{ account }} is ahead of pace until ${{ time: formatUpcomingTimestamp(pacedUntil, timestampFormat) }}`;
}

function PacedWaitActions({ environmentId, threadId }: PacedProps) {
  const gt = useGT();
  const threadRef = scopeThreadRef(environmentId, threadId);
  const projection = useQuietThreadProjection(threadRef)?.projection;
  const resume = useAtomCommand(threadEnvironment.resumeThreadQueue, { reportFailure: false });
  const updateMetadata = useAtomCommand(threadEnvironment.updateMetadata, {
    reportFailure: false,
  });
  const permitted = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const [pending, setPending] = useState(false);
  const runId = projection ? pacedWaitRunId(projection) : null;

  async function perform(
    run: () => ReturnType<typeof resume> | ReturnType<typeof updateMetadata>,
    failure: string,
  ) {
    setPending(true);
    const result = await run();
    setPending(false);
    if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
      const cause = squashAtomCommandFailure(result);
      toastManager.add({
        type: "error",
        title: failure,
        description: cause instanceof Error ? cause.message : gt`An error occurred.`,
      });
    }
  }

  const disabled = pending || !permitted;
  return (
    <>
      {runId === null ? null : (
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                size="xs"
                variant="ghost"
                disabled={disabled}
                // Starting one queued run is the user's override of the pacing hold.
                onClick={() =>
                  void perform(
                    () => resume({ environmentId, input: { threadId, runId } }),
                    gt`Could not run now`,
                  )
                }
              >
                <T>Run now</T>
              </Button>
            }
          />
          <TooltipPopup side="top">
            <T>Starts the queued turn now. Later turns stay paced.</T>
          </TooltipPopup>
        </Tooltip>
      )}
      <Button
        size="xs"
        variant="ghost"
        disabled={disabled}
        onClick={() =>
          void perform(
            () => updateMetadata({ environmentId, input: { threadId, paced: null } }),
            gt`Failed to update pacing`,
          )
        }
      >
        <T>Stop pacing</T>
      </Button>
    </>
  );
}
