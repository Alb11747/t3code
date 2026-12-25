import { useAtomValue } from "@effect/atom-react";
import { buildPendingUserInputAnswers } from "@t3tools/client-runtime/state/pending-user-input";
import { userInputDraftKey } from "@t3tools/client-runtime/state/thread-requests";
import type { EnvironmentId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { T, useGT } from "gt-react";
import * as Atom from "effect/reactivity/Atom";
import { MessageCircleQuestionMarkIcon } from "lucide-react";
import { useState } from "react";

import { usePendingUserInputAnswers } from "../../questionAttachments";
import { derivePendingUserInputs, type PendingUserInput } from "../../session-logic";
import { environmentThreadDetails } from "../../state/threads";
import { Button } from "../ui/button";
import { ComposerBanner } from "./ComposerBanner";
import {
  chooseAsker,
  type QuestionAsker,
  usePromptHelperStore,
  waitsAfterRestart,
  workingHelperRef,
} from "./promptHelperLogic.fork";

const NO_THREAD_ATOM = Atom.make(null);

export interface QuestionAskerProps {
  readonly asker: QuestionAsker;
  /** Shows the other agent's question. Null while only one of them asks. */
  readonly onSwitch: (() => void) | null;
  /** Lets the helper guess what is still unanswered. Null for the main agent. */
  readonly onSkip: (() => void) | null;
}

/** Picks between the thread's own question and its prompt helper's. */
export function usePromptHelperQuestions(input: {
  readonly environmentId: EnvironmentId;
  readonly activeThreadId: ThreadId | null;
  readonly mainUserInputs: PendingUserInput[];
  readonly respond: (requestId: RuntimeRequestId, answers: Record<string, unknown>) => void;
}) {
  const { environmentId, activeThreadId, mainUserInputs, respond } = input;
  const run = usePromptHelperStore((state) =>
    activeThreadId === null ? undefined : state.runs[activeThreadId],
  );
  const helperRef = workingHelperRef(run, environmentId);
  const helperThreadId = helperRef?.threadId ?? null;
  const requests = useAtomValue(
    helperRef === null ? NO_THREAD_ATOM : environmentThreadDetails.pendingRequestsAtom(helperRef),
  );
  const restarted = useAtomValue(
    helperRef === null ? NO_THREAD_ATOM : environmentThreadDetails.quietThreadAtom(helperRef),
    (helper) => !!run && !!helper && waitsAfterRestart(helper.projection, run.messageId),
  );
  // One the helper no longer waits for needs no answer: it went on with its best guess.
  const open =
    helperRef &&
    requests?.userInputs.find(
      (entry) =>
        entry.responseCapability === "live" ||
        (restarted && entry.responseCapability === "message"),
    );
  const helperInput = open ? derivePendingUserInputs([open])[0] : undefined;
  const asking = { main: mainUserInputs.length > 0, helper: helperInput !== undefined };
  const [shown, setShown] = useState<{
    readonly threadId: ThreadId | null;
    readonly asker: QuestionAsker | null;
  }>({ threadId: activeThreadId, asker: null });
  const asker = chooseAsker(asking, shown.threadId === activeThreadId ? shown.asker : null);
  if (shown.threadId !== activeThreadId || shown.asker !== asker) {
    setShown({ threadId: activeThreadId, asker });
  }
  const both = asking.main && asking.helper;
  const askerProps: QuestionAskerProps | null =
    asker === null || !asking.helper
      ? null
      : {
          asker,
          onSwitch: both
            ? () =>
                setShown({
                  threadId: activeThreadId,
                  asker: asker === "main" ? "helper" : "main",
                })
            : null,
          onSkip:
            asker === "helper" && helperInput
              ? () => {
                  const answers =
                    usePendingUserInputAnswers.getState()[
                      userInputDraftKey(environmentId, helperThreadId, helperInput.requestId)
                    ] ?? {};
                  respond(
                    helperInput.requestId,
                    Object.fromEntries(
                      helperInput.questions.map((question) => [
                        question.id,
                        buildPendingUserInputAnswers([question], answers)?.[question.id] ??
                          "Skipped. Use your best guess.",
                      ]),
                    ),
                  );
                }
              : null,
        };
  return {
    asker,
    questionThreadId: asker === "helper" ? helperThreadId : activeThreadId,
    pendingUserInputs: asker === "helper" && helperInput ? [helperInput] : mainUserInputs,
    askerProps,
  };
}

/** Says who asks the question below, once a prompt helper is asking too. */
export function QuestionAskerRow({ asker, onSwitch, onSkip }: QuestionAskerProps) {
  const gt = useGT();
  return (
    <ComposerBanner.Row>
      <ComposerBanner.Icon>
        <MessageCircleQuestionMarkIcon />
      </ComposerBanner.Icon>
      <ComposerBanner.Content>
        <span className="font-medium">
          {asker === "helper" ? gt`Help me write` : gt`Main agent`}
        </span>
        {onSwitch ? (
          <>
            <ComposerBanner.Separator />
            <span className="min-w-0 truncate text-muted-foreground">
              {asker === "helper"
                ? gt`The main agent is waiting too`
                : gt`Help me write is waiting too`}
            </span>
          </>
        ) : null}
      </ComposerBanner.Content>
      <ComposerBanner.Actions className="flex-nowrap">
        {onSwitch ? (
          <Button size="xs" variant="ghost" onClick={onSwitch}>
            <T>Switch</T>
          </Button>
        ) : null}
        {onSkip ? (
          <Button size="xs" variant="ghost" onClick={onSkip}>
            <T>Skip, use best guess</T>
          </Button>
        ) : null}
      </ComposerBanner.Actions>
    </ComposerBanner.Row>
  );
}
