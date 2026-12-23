import { useAtomValue } from "@effect/atom-react";
import { atomCommandFailureMessage } from "@t3tools/client-runtime/state/runtime";
import {
  PROMPT_CLEANUP_MAX_CHARS,
  PROMPT_CLEANUP_MAX_OBJECTS,
  type ProjectId,
  type ResolvedKeybindingsConfig,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import { type MentionChange, promptObjectLegend } from "@t3tools/shared/promptAssist.fork";
import { T, useGT, useMessages } from "gt-react";
import { SpellCheckIcon, TriangleAlertIcon } from "lucide-react";
import { use, useEffect } from "react";

import { isCommandPaletteOpen } from "../../commandPaletteBus";
import { useCopyToClipboard } from "../../hooks/useCopyToClipboard";
import { getClientSettings } from "../../hooks/useSettings";
import { useStableCallback } from "../../hooks/useStableCallback";
import { shortcutLabelForCommand } from "../../keybindings";
import { useOwnerWindow } from "../../lib/ownerWindow";
import { registerCommands } from "../../shortcuts/dispatcher";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { Spinner } from "../ui/spinner";
import { BackgroundThreadContext } from "./backgroundThread";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import {
  type AppliedCleanup,
  applyCleanup,
  type CleanupDraft,
  cleanupAsText,
  draftIsUnchanged,
  isSafeCleanup,
  readCleanupRun,
  setCleanupRun,
  snapshotDraft,
  usePromptCleanupStore,
} from "./promptCleanup.fork";
import { isSideChatCommandTarget, isSideChatShortcutTarget } from "./useChatShortcuts";
import { OPEN_MODAL_DIALOG_SELECTOR } from "./useComposerStash";

/** Connects a composer to Clean up: its button, shortcut, status line and draft. */
export function usePromptCleanup(input: {
  readonly threadRef: ScopedThreadRef;
  readonly projectId: ProjectId | null;
  /** False while the composer holds something other than this thread's draft. */
  readonly available: boolean;
  /** Set while the draft is on its way out, when a result has to wait. */
  readonly busy: boolean;
  readonly hidden: boolean;
  readonly prompt: string;
  readonly keybindings: ResolvedKeybindingsConfig;
  readonly readDraft: () => CleanupDraft;
  /** A comment being typed in a quote's popover, which a new draft would discard. */
  readonly hasUnsavedComment: () => boolean;
  readonly readSelection: () => { readonly start: number; readonly end: number } | undefined;
  /** False when the composer refused, leaving the draft as it was. */
  readonly replaceDraft: (
    text: string,
    options: {
      readonly focus: boolean;
      readonly records?: Pick<AppliedCleanup, "reviewComments" | "previewAnnotations">;
    },
  ) => boolean;
  readonly undo: () => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const view = useOwnerWindow();
  const embedded = use(BackgroundThreadContext);
  const { environmentId, threadId } = input.threadRef;
  const run = usePromptCleanupStore((state) => state.runs[threadId]);
  const permitted = useAtomValue(serverEnvironment.cleanUpPrompt.permissionAtom(environmentId));
  const supported = useAtomValue(
    serverEnvironment.configValueAtom(environmentId),
    (config) => config?.environment.capabilities.promptCleanup === true,
  );
  const protectCode = useAtomValue(
    serverEnvironment.configValueAtom(environmentId),
    (config) => config?.settings.promptCleanupProtectsCode !== false,
  );
  const request = useAtomCommand(serverEnvironment.cleanUpPrompt);
  const { copyToClipboard, isCopied } = useCopyToClipboard();
  const enabled = input.available && permitted && supported && !input.hidden;

  const start = useStableCallback(() => {
    if (!enabled || input.busy || readCleanupRun(threadId)?.phase === "running") return;
    const tooLong = () =>
      setCleanupRun(threadId, { phase: "failed", message: gt`This draft is too long.` });
    const draft = input.readDraft();
    // Checked first, because masking a very long text would hold up typing.
    if (draft.prompt.length > PROMPT_CLEANUP_MAX_CHARS) return tooLong();
    const snapshot = snapshotDraft(draft, input.readSelection(), protectCode);
    if (snapshot === null) return;
    const objects = promptObjectLegend(snapshot.masked.objects);
    if (objects.length > PROMPT_CLEANUP_MAX_OBJECTS) return tooLong();
    const controller = new AbortController();
    const running = {
      phase: "running",
      stop: () => {
        controller.abort();
        setCleanupRun(threadId, null);
      },
    } as const;
    setCleanupRun(threadId, running);
    void request(
      {
        environmentId,
        input: {
          projectId: input.projectId,
          threadId,
          text: snapshot.masked.text,
          objects,
          dictionary: getClientSettings().speechCustomWords,
        },
      },
      { signal: controller.signal },
    ).then((result) => {
      // Stopped, or replaced by a later run.
      if (readCleanupRun(threadId) !== running) return;
      setCleanupRun(
        threadId,
        result._tag === "Failure"
          ? { phase: "failed", message: atomCommandFailureMessage(result, m) }
          : isSafeCleanup(snapshot, result.value)
            ? { phase: "ready", snapshot, result: result.value }
            : {
                phase: "failed",
                message: gt`The model changed something it has to keep, such as code or a file.`,
              },
      );
    });
  });

  const applyResult = useStableCallback(() => {
    // Read again: another window can show the same draft and take the result first.
    const ready = readCleanupRun(threadId);
    if (ready?.phase !== "ready") return;
    const { snapshot, result } = ready;
    const applied = applyCleanup(snapshot, result);
    const { text: after, note, suggestion } = applied;
    const before = snapshot.draft.prompt;
    setCleanupRun(
      threadId,
      draftIsUnchanged(snapshot, input.readDraft()) &&
        !input.hasUnsavedComment() &&
        (after === before || input.replaceDraft(after, { focus: false, records: applied }))
        ? { phase: "applied", before, after, note, suggestion }
        : { phase: "conflict", text: cleanupAsText(snapshot, result) },
    );
  });
  const canApply = enabled && !input.busy;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- a result arrives outside React and has to wait for the composer that holds its draft
  useEffect(() => {
    if (run?.phase === "ready" && canApply) applyResult();
  }, [run, canApply, applyResult]);

  const isEmpty = input.prompt.trim() === "";
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- a sent or emptied draft ends its result in the store, or its note would show again on the next draft
  useEffect(() => {
    if (!isEmpty || input.hidden) return;
    const { phase } = readCleanupRun(threadId) ?? {};
    if (phase === "applied" || phase === "failed") setCleanupRun(threadId, null);
  }, [isEmpty, input.hidden, threadId]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers this composer with the shortcut dispatcher while it is on screen
  useEffect(() => {
    if (!enabled) return;
    return registerCommands(
      {
        "composer.cleanUp": (event) => {
          if (isCommandPaletteOpen(view) || view.document.querySelector(OPEN_MODAL_DIALOG_SELECTOR))
            return false;
          if (embedded && !isSideChatCommandTarget(event.target)) return false;
          event.preventDefault();
          if (!event.repeat) start();
        },
      },
      { view, when: (event) => isSideChatShortcutTarget(event.target) === embedded },
    );
  }, [enabled, start, view, embedded]);

  const dismiss = () => setCleanupRun(threadId, null);
  const banner = ((): ComposerBannerStackItem | null => {
    if (!run || !enabled) return null;
    const base = {
      id: "prompt-cleanup",
      variant: "info",
      icon: <SpellCheckIcon />,
      dismissLabel: gt`Dismiss`,
      onDismiss: dismiss,
    } as const;
    if (run.phase === "failed") {
      return {
        ...base,
        variant: "error",
        title: gt`Clean up failed, draft unchanged`,
        description: run.message,
      };
    }
    if (run.phase === "conflict") {
      return {
        ...base,
        title: gt`Draft changed, cleanup not applied`,
        actions: (
          <Button size="xs" variant="ghost" onClick={() => copyToClipboard(run.text, undefined)}>
            {isCopied ? gt`Copied` : gt`Copy result`}
          </Button>
        ),
      };
    }
    if (run.phase !== "applied") return null;
    const { note, suggestion } = run;
    // Undo and Apply act on the text they were offered for, so they go once it changes.
    const showsResult = input.prompt === run.after;
    const showsSuggestion = !showsResult && input.prompt === suggestion?.text;
    const undo =
      (showsResult && run.after !== run.before) || showsSuggestion ? (
        <Button size="xs" variant="ghost" onClick={input.undo}>
          <T>Undo</T>
        </Button>
      ) : null;
    if (showsSuggestion) return { ...base, title: gt`Suggestion applied`, actions: undo };
    if (!showsResult && note === null) return null;
    return {
      ...base,
      title: !showsResult
        ? gt`Note about your draft`
        : run.after === run.before
          ? gt`Nothing to clean up`
          : gt`Draft cleaned up`,
      actions: undo,
      ...(note === null
        ? {}
        : {
            children: (
              <CleanupNote
                note={note}
                changes={showsResult ? (suggestion?.changes ?? []) : []}
                onApply={
                  showsResult && suggestion
                    ? () => input.replaceDraft(suggestion.text, { focus: true })
                    : null
                }
              />
            ),
          }),
    };
  })();

  const running = run?.phase === "running";
  const shortcut = shortcutLabelForCommand(input.keybindings, "composer.cleanUp");
  const label = running
    ? gt`Stop cleaning up`
    : shortcut
      ? gt`Clean up draft (${{ shortcut }})`
      : gt`Clean up draft`;
  const button = enabled ? (
    <SharedTooltipTrigger
      render={
        <Button
          type="button"
          variant="ghost"
          size="icon-sm"
          aria-label={label}
          disabled={!running && isEmpty}
          onClick={running ? run.stop : start}
        />
      }
      label={label}
    >
      {running ? <Spinner size="sm" aria-hidden /> : <SpellCheckIcon />}
    </SharedTooltipTrigger>
  ) : null;

  return { button, banner, start: enabled ? start : null };
}

function CleanupNote({
  note,
  changes,
  onApply,
}: {
  readonly note: string;
  readonly changes: ReadonlyArray<MentionChange>;
  readonly onApply: (() => void) | null;
}) {
  const gt = useGT();
  return (
    <div className="flex flex-wrap items-end gap-x-3 gap-y-1.5 ps-8 pe-1 pb-1.5 sm:ps-7">
      <div className="grid min-w-48 flex-1 gap-1">
        <p className="text-pretty wrap-anywhere">{note}</p>
        {changes.map(({ from, to, missing }) => (
          <p key={from} className="flex items-start gap-1.5 text-muted-foreground wrap-anywhere">
            <TriangleAlertIcon aria-hidden className="size-3 h-lh shrink-0 text-warning" />
            <span>
              {to === null
                ? gt`Leaves out ${{ from }}`
                : missing
                  ? gt`Changes a file mention: ${{ from }} → ${{ to }} (file not found)`
                  : gt`Changes a file mention: ${{ from }} → ${{ to }}`}
            </span>
          </p>
        ))}
      </div>
      {onApply ? (
        <Button size="xs" variant="outline" onClick={onApply}>
          <T>Apply suggestion</T>
        </Button>
      ) : null}
    </div>
  );
}
