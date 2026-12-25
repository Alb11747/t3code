import { useAtomValue } from "@effect/atom-react";
import { atomCommandFailureMessage } from "@t3tools/client-runtime/state/runtime";
import { CommandId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  PROMPT_CLEANUP_MAX_CHARS,
  PROMPT_HELPER_DRIVERS,
} from "@t3tools/contracts/promptAssist.fork";
import type { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  buildPromptHelperMessage,
  parsePromptReply,
  promptHelperRetryMessage,
  promptObjectLegend,
} from "@t3tools/shared/promptAssist.fork";
import * as Atom from "effect/reactivity/Atom";
import { T, useGT, useMessages } from "gt-react";
import { CheckIcon, ChevronDownIcon, MessageCircleQuestionMarkIcon } from "lucide-react";
import { useEffect, useState } from "react";

import { useComposerDraftStore } from "../../composerDraftStore";
import { useStableCallback } from "../../hooks/useStableCallback";
import { cn, newMessageId, newThreadId, randomUUID } from "../../lib/utils";
import { deriveTimelineEntriesFromVisibleTurnItems } from "../../session-logic";
import {
  readThreadShell,
  useAssistantMessageText,
  useThreadShell,
  useTimelineVisibleTurnItems,
} from "../../state/entities";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentShellStatus } from "../../state/shell";
import { environmentThreadDetails, threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { useOrchestrationCommand } from "../../state/use-orchestration-command";
import { Button } from "../ui/button";
import { Spinner } from "../ui/spinner";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import { liveWorkEntryLabel } from "./MessagesTimeline.logic";
import type { PromptAssistInput } from "./PromptAssist.fork";
import { MentionWarnings } from "./PromptCleanup.fork";
import { commentsById, snapshotWholeDraft } from "./promptCleanupLogic.fork";
import {
  type PromptHelperRun,
  type PromptHelperReply,
  promptHelperReply,
  readPromptHelperRun,
  setPromptHelperRun,
  startedFrom,
  usePromptHelperStore,
  workingHelperRef,
  writtenPrompt,
} from "./promptHelperLogic.fork";

const NO_HELPER_ATOM = Atom.make(null);

/** The thread's agent, which a helper runs on. */
export interface PromptHelperAgent {
  readonly driver: ProviderDriverKind;
  /** Used for a draft; a thread's helper keeps the thread's own model and its warm cache. */
  readonly modelSelection: ModelSelection;
  readonly runtimeMode: RuntimeMode;
  readonly attachmentCount: number;
  /** Shortens the paths in its steps. */
  readonly workspaceRoot: string | undefined;
}

/** Connects a composer to Help me write: a hidden, read-only side chat that writes the draft. */
export function usePromptHelper(input: PromptAssistInput & { readonly agent: PromptHelperAgent }) {
  const gt = useGT();
  const m = useMessages();
  const { environmentId, threadId } = input.threadRef;
  const { agent, projectId } = input;
  const saved = usePromptHelperStore((state) => state.runs[threadId]);
  const run = saved?.environmentId === environmentId ? saved : undefined;
  const helperRef = workingHelperRef(run, environmentId);
  const [expandedRun, setExpandedRun] = useState<string | null>(null);
  // A string, so a step that changes nothing here does not render the composer again.
  const replyKey = useAtomValue(
    helperRef === null ? NO_HELPER_ATOM : environmentThreadDetails.quietThreadAtom(helperRef),
    (helper) =>
      run?.outcome === null
        ? JSON.stringify(promptHelperReply(helper?.projection ?? null, run.messageId))
        : "null",
  );
  const reply = JSON.parse(replyKey) as PromptHelperReply | null;
  const supported = useAtomValue(
    serverEnvironment.configValueAtom(environmentId),
    (config) => config?.environment.capabilities.promptHelper === true,
  );
  const instructions = useAtomValue(
    serverEnvironment.configValueAtom(environmentId),
    (config) => config?.settings.promptWritingInstructions ?? "",
  );
  const forkSideChat = useAtomCommand(threadEnvironment.forkSideChat, { reportFailure: false });
  const createThread = useAtomCommand(threadEnvironment.create, { reportFailure: false });
  const deleteThread = useAtomCommand(threadEnvironment.delete, { reportFailure: false });
  const interruptTurn = useAtomCommand(threadEnvironment.interruptTurn, { reportFailure: false });
  const startThreadTurn = useOrchestrationCommand(threadEnvironment.startTurn, {
    reportFailure: false,
  });
  const enabled = input.available && supported && !input.hidden && projectId !== null;
  // The driver only matters when a run starts: its result applies whatever is picked by then.
  const canStart = enabled && PROMPT_HELPER_DRIVERS.has(agent.driver);
  const hasThread = useThreadShell(input.threadRef) !== null;
  const isEmpty = input.draft.prompt.trim() === "";
  const text = useAssistantMessageText(
    helperRef,
    reply?.state === "done" ? reply.itemId : undefined,
  );
  const written =
    run && text !== null
      ? {
          run,
          reply: text,
          // An unreadable reply is asked for again whatever the draft holds now.
          matches: startedFrom(run, input.draft) || parsePromptReply(text, run.mark) === null,
        }
      : null;
  // Not saved as the outcome: after a restart the server may continue the helper by itself.
  const stopped = reply?.state === "stopped";
  const running = run !== undefined && run.outcome === null && written === null && !stopped;
  const canRefine =
    run !== undefined &&
    run.outcome !== null &&
    run.outcome.phase !== "closed" &&
    run.projectId === projectId &&
    run.wrote &&
    !isEmpty;

  /** Deleting a thread takes its helpers along, but a draft that never became one has no such step. */
  const discard = (unused: PromptHelperRun) => {
    if (!unused.forDraft) return;
    void deleteThread({
      environmentId: unused.environmentId,
      input: { threadId: unused.helperThreadId },
    });
  };
  const discardAbandoned = useStableCallback((currentThreadId: string) => {
    const drafts = useComposerDraftStore.getState();
    for (const [id, other] of Object.entries(usePromptHelperStore.getState().runs)) {
      const ref = { environmentId, threadId: ThreadId.make(id) };
      if (id === currentThreadId || other.environmentId !== environmentId || !other.forDraft)
        continue;
      if (drafts.getDraftSessionByRef(ref) !== null || readThreadShell(ref) !== null) continue;
      setPromptHelperRun(id, null);
      discard(other);
    }
  });
  const threadsLoaded = useEnvironmentShellStatus(environmentId) === "live";
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- a discarded draft has no composer left to stop its helper, so the next one on screen does, once the server's threads show which drafts became one
  useEffect(() => {
    if (threadsLoaded && !input.hidden) discardAbandoned(threadId);
  }, [threadsLoaded, input.hidden, threadId, discardAbandoned]);

  const fail = (failed: PromptHelperRun, message: string) => {
    if (readPromptHelperRun(threadId)?.messageId !== failed.messageId) return;
    setPromptHelperRun(threadId, { ...failed, outcome: { phase: "failed", message } });
  };
  const send = async (next: PromptHelperRun, text: string) => {
    const turn = await startThreadTurn({
      environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId: next.helperThreadId,
        message: { messageId: next.messageId, role: "user", text, attachments: [] },
        runtimeMode: agent.runtimeMode,
        interactionMode: "default",
        createdAt: new Date().toISOString(),
      },
    });
    if (turn._tag === "Failure") fail(next, atomCommandFailureMessage(turn, m));
  };

  const start = useStableCallback(() => {
    const previous = readPromptHelperRun(threadId);
    if (!canStart || projectId === null || input.busy || running) return;
    discardAbandoned(threadId);
    if (previous && !canRefine) discard(previous);
    const draft = input.readDraft();
    const mark = randomUUID().slice(0, 8);
    const next: PromptHelperRun = {
      environmentId,
      projectId,
      helperThreadId: canRefine && previous ? previous.helperThreadId : newThreadId(),
      messageId: newMessageId(),
      mark,
      prompt: draft.prompt,
      comments: commentsById(draft),
      outcome: null,
      forDraft: !hasThread,
      wrote: canRefine,
    };
    setPromptHelperRun(threadId, next);
    if (draft.prompt.length > PROMPT_CLEANUP_MAX_CHARS)
      return fail(next, gt`This draft is too long.`);
    const { masked } = snapshotWholeDraft(draft);
    const text = buildPromptHelperMessage({
      instructions,
      text: masked.text,
      objects: promptObjectLegend(masked.objects),
      attachmentCount: agent.attachmentCount,
      refining: canRefine,
      mark,
    });
    void (async () => {
      if (!canRefine) {
        // Stored on the server, so every viewer sees the same title.
        const title = "Help me write";
        const session = useComposerDraftStore.getState().getDraftSessionByRef(input.threadRef);
        const created = !hasThread
          ? await createThread({
              environmentId,
              input: {
                threadId: next.helperThreadId,
                projectId,
                title,
                modelSelection: agent.modelSelection,
                runtimeMode: agent.runtimeMode,
                interactionMode: "default",
                branch: session?.branch ?? null,
                worktreePath: session?.worktreePath ?? null,
                promptHelperFor: threadId,
              },
            })
          : await forkSideChat({
              environmentId,
              input: {
                sourceThreadId: threadId,
                targetThreadId: next.helperThreadId,
                promptHelper: true,
                title,
              },
            });
        if (created._tag === "Failure") return fail(next, atomCommandFailureMessage(created, m));
      }
      // Stopped before its first turn, which would otherwise start now.
      if (readPromptHelperRun(threadId)?.messageId !== next.messageId) return discard(next);
      await send(next, text);
    })();
  });

  const forget = useStableCallback(() => {
    if (run === undefined) return;
    setPromptHelperRun(threadId, null);
    discard(run);
  });
  const stop = useStableCallback(() => {
    if (run === undefined) return;
    setPromptHelperRun(threadId, null);
    void interruptTurn({ environmentId, input: { threadId: run.helperThreadId } }).then(() =>
      discard(run),
    );
  });

  const replace = useStableCallback((focus: boolean) => {
    if (written === null) return;
    const result = writtenPrompt(written.run, written.reply, input.readDraft());
    if (result === null) {
      if (written.run.retried)
        return fail(written.run, gt`The helper finished without writing a message.`);
      const next = { ...written.run, messageId: newMessageId(), retried: true };
      setPromptHelperRun(threadId, next);
      void send(next, promptHelperRetryMessage(next.mark));
      return;
    }
    if (!input.replaceDraft(result.text, { focus, records: result })) return;
    setPromptHelperRun(threadId, {
      ...written.run,
      wrote: true,
      outcome: { phase: "applied", after: result.text, changes: result.changes },
    });
  });
  const canApply =
    enabled && !input.busy && written !== null && written.matches && !input.hasUnsavedComment();
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- the message arrives from the server and has to wait for the composer that holds its draft
  useEffect(() => {
    if (canApply) replace(false);
  }, [canApply, replace]);

  const failure =
    reply?.state === "failed"
      ? (reply.message ?? gt`The helper finished without writing a message.`)
      : null;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- records how the server's run ended, so the helper's transcript is not followed any longer
  useEffect(() => {
    if (run?.outcome !== null || failure === null) return;
    setPromptHelperRun(threadId, { ...run, outcome: { phase: "failed", message: failure } });
  }, [run, failure, threadId]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- a sent or emptied draft ends its helper, so the next use starts a new one
  useEffect(() => {
    if (isEmpty && !input.hidden && run?.wrote && run.outcome && run.outcome.phase !== "closed") {
      setPromptHelperRun(threadId, { ...run, outcome: { phase: "closed" } });
    }
  }, [isEmpty, input.hidden, run, threadId]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- once the server has the thread it owns the helper, and a finished run needs no record
  useEffect(() => {
    if (!run || !hasThread) return;
    if (run.outcome?.phase === "closed") setPromptHelperRun(threadId, null);
    else if (run.forDraft) setPromptHelperRun(threadId, { ...run, forDraft: false });
  }, [run, hasThread, threadId]);

  const banner = ((): ComposerBannerStackItem | null => {
    if (!run || !enabled) return null;
    const base = { id: "prompt-helper", variant: "info", dismissLabel: gt`Dismiss` } as const;
    const { outcome } = run;
    if (outcome?.phase === "failed" || stopped) {
      return {
        ...base,
        variant: "error",
        icon: <MessageCircleQuestionMarkIcon />,
        title: gt`Help me write failed, draft unchanged`,
        description:
          outcome?.phase === "failed"
            ? outcome.message
            : gt`The helper was stopped before it finished.`,
        onDismiss: forget,
      };
    }
    if (outcome?.phase === "applied") {
      // Undo acts on the text it was offered for, so it goes once that changes.
      if (input.draft.prompt !== outcome.after) return null;
      return {
        ...base,
        icon: <CheckIcon />,
        title: gt`Message written`,
        actions: (
          <Button size="xs" variant="ghost" onClick={input.undo}>
            <T>Undo</T>
          </Button>
        ),
        onDismiss: () =>
          setPromptHelperRun(threadId, { ...run, outcome: { ...outcome, after: null } }),
        ...(outcome.changes.length === 0
          ? {}
          : {
              children: (
                <div className="grid gap-1 ps-8 pe-1 pb-1.5 sm:ps-7">
                  <MentionWarnings changes={outcome.changes} />
                </div>
              ),
            }),
      };
    }
    if (written !== null) {
      return {
        ...base,
        icon: <CheckIcon />,
        title: gt`Message ready`,
        description: gt`You edited the draft in the meantime`,
        actions: (
          <Button size="xs" variant="outline" onClick={() => replace(true)}>
            <T>Replace draft</T>
          </Button>
        ),
        dismissLabel: gt`Keep my draft`,
        onDismiss: forget,
      };
    }
    if (helperRef === null) return null;
    const expanded = expandedRun === run.messageId;
    return {
      id: base.id,
      variant: base.variant,
      icon: <Spinner size="sm" />,
      title: gt`Help me write`,
      ...(expanded
        ? { children: <HelperSteps helperRef={helperRef} workspaceRoot={agent.workspaceRoot} /> }
        : {
            description: (
              <LatestHelperStep helperRef={helperRef} workspaceRoot={agent.workspaceRoot} />
            ),
          }),
      actions: (
        <>
          <Button size="xs" variant="ghost" onClick={stop}>
            <T>Stop</T>
          </Button>
          <Button
            size="icon-xs"
            variant="ghost"
            aria-expanded={expanded}
            aria-label={expanded ? gt`Hide activity` : gt`Show activity`}
            onClick={() => setExpandedRun(expanded ? null : run.messageId)}
          >
            <ChevronDownIcon className={cn("size-3.5", !expanded && "rotate-180")} />
          </Button>
        </>
      ),
    };
  })();

  return {
    start: canStart ? start : null,
    stop,
    running,
    canRefine,
    banner,
  };
}

interface HelperStepsProps {
  readonly helperRef: ScopedThreadRef;
  readonly workspaceRoot: string | undefined;
}

/** What the helper has looked at. Refused tools and its own reasoning say nothing useful here. */
function useHelperSteps({ helperRef, workspaceRoot }: HelperStepsProps) {
  const m = useMessages();
  const items = useTimelineVisibleTurnItems(helperRef);
  return deriveTimelineEntriesFromVisibleTurnItems({
    visibleTurnItems: items,
    optimisticMessages: [],
  }).flatMap((entry) =>
    entry.kind === "work" &&
    entry.entry.tone === "tool" &&
    entry.entry.itemType !== "user_input_request" &&
    entry.entry.toolLifecycleStatus !== "failed" &&
    entry.entry.toolLifecycleStatus !== "declined"
      ? [{ id: entry.id, label: liveWorkEntryLabel(entry.entry, workspaceRoot, true, m) }]
      : [],
  );
}

function LatestHelperStep(props: HelperStepsProps) {
  return useHelperSteps(props).at(-1)?.label ?? null;
}

function HelperSteps(props: HelperStepsProps) {
  return (
    <ol className="grid gap-1 ps-8 pe-2 pb-1.5 text-muted-foreground sm:ps-7">
      {useHelperSteps(props)
        .slice(-6)
        .map(({ id, label }) => (
          <li key={id} className="truncate last:text-foreground">
            {label}
          </li>
        ))}
    </ol>
  );
}
