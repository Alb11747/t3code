import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ResolvedKeybindingsConfig } from "@t3tools/contracts/keybindings";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { useGT } from "gt-react";
import {
  MessageCircleQuestionMarkIcon,
  PencilLineIcon,
  SpellCheckIcon,
  SquareIcon,
} from "lucide-react";
import { use, useEffect } from "react";

import { isCommandPaletteOpen } from "../../commandPaletteBus";
import { useStableCallback } from "../../hooks/useStableCallback";
import { shortcutLabelForCommand } from "../../keybindings";
import { useOwnerWindow } from "../../lib/ownerWindow";
import { registerCommands } from "../../shortcuts/dispatcher";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuPopup, MenuShortcut, MenuTrigger } from "../ui/menu";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { Spinner } from "../ui/spinner";
import { BackgroundThreadContext } from "./backgroundThread";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import { useComposerMenuProps } from "./composerEventScope";
import { usePromptCleanup } from "./PromptCleanup.fork";
import type { AppliedCleanup, CleanupDraft } from "./promptCleanupLogic.fork";
import { type PromptHelperAgent, usePromptHelper } from "./PromptHelper.fork";
import { isSideChatCommandTarget, isSideChatShortcutTarget } from "./useChatShortcuts";
import { OPEN_MODAL_DIALOG_SELECTOR } from "./useComposerStash";

export interface PromptAssistInput {
  readonly threadRef: ScopedThreadRef;
  readonly projectId: ProjectId | null;
  /** False while the composer holds something other than this thread's draft. */
  readonly available: boolean;
  /** Set while the draft is on its way out, when a result has to wait. */
  readonly busy: boolean;
  readonly hidden: boolean;
  readonly draft: CleanupDraft;
  /** The draft as it is now, for callbacks. */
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
}

/** The composer's Clean up and Help me write: one menu, their shortcuts and status lines. */
export function usePromptAssist(
  input: PromptAssistInput & {
    readonly agent: PromptHelperAgent;
    readonly keybindings: ResolvedKeybindingsConfig;
    /** Asks for a next prompt; null where this server or user cannot. */
    readonly suggestPrompt: (() => void) | null;
  },
) {
  const gt = useGT();
  const view = useOwnerWindow();
  const embedded = use(BackgroundThreadContext);
  const menuProps = useComposerMenuProps();
  const cleanup = usePromptCleanup(input);
  const helper = usePromptHelper(input);
  const running = cleanup.stop !== null || helper.running;
  const stop = cleanup.stop ?? helper.stop;
  const isEmpty = input.draft.prompt.trim() === "";
  const enabled = cleanup.start !== null || helper.start !== null;
  const canSuggest = input.suggestPrompt !== null;

  // One at a time, because both write the same draft.
  const cleanUp = useStableCallback(() => {
    if (!running) cleanup.start?.();
  });
  const helpMeWrite = useStableCallback(() => {
    if (!running) helper.start?.();
  });
  const suggestPrompt = useStableCallback(() => input.suggestPrompt?.());
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers this composer with the shortcut dispatcher while it is on screen
  useEffect(() => {
    if (!enabled && !canSuggest) return;
    const command = (run: () => void) => (event: KeyboardEvent) => {
      if (isCommandPaletteOpen(view) || view.document.querySelector(OPEN_MODAL_DIALOG_SELECTOR))
        return false;
      if (embedded && !isSideChatCommandTarget(event.target)) return false;
      event.preventDefault();
      if (!event.repeat) run();
    };
    return registerCommands(
      {
        ...(enabled && {
          "composer.cleanUp": command(cleanUp),
          "composer.helpMeWrite": command(helpMeWrite),
        }),
        ...(canSuggest && { "composer.suggestPrompt": command(suggestPrompt) }),
      },
      { view, when: (event) => isSideChatShortcutTarget(event.target) === embedded },
    );
  }, [enabled, canSuggest, cleanUp, helpMeWrite, suggestPrompt, view, embedded]);

  const label = !running
    ? gt`Improve draft`
    : cleanup.stop
      ? gt`Cleaning up`
      : gt`Help me write is working`;
  const shortcut = (command: "composer.cleanUp" | "composer.helpMeWrite") => {
    const keys = shortcutLabelForCommand(input.keybindings, command);
    return keys ? <MenuShortcut>{keys}</MenuShortcut> : null;
  };
  // A running helper can be stopped while its question hides the actions.
  const button =
    enabled || running ? (
      <Menu>
        <SharedTooltipTrigger
          render={
            <MenuTrigger
              render={<Button type="button" variant="ghost" size="icon-sm" aria-label={label} />}
            />
          }
          label={label}
        >
          {running ? <Spinner size="sm" aria-hidden /> : <PencilLineIcon />}
        </SharedTooltipTrigger>
        <MenuPopup align="start" className="min-w-60" {...menuProps}>
          {running ? (
            <MenuItem onClick={stop}>
              <SquareIcon />
              {gt`Stop`}
            </MenuItem>
          ) : (
            <>
              {cleanup.start ? (
                <MenuItem disabled={isEmpty} onClick={cleanUp}>
                  <SpellCheckIcon />
                  {gt`Clean up`}
                  {shortcut("composer.cleanUp")}
                </MenuItem>
              ) : null}
              {helper.start ? (
                <MenuItem onClick={helpMeWrite}>
                  <MessageCircleQuestionMarkIcon />
                  {helper.canRefine ? gt`Refine again` : gt`Help me write`}
                  {shortcut("composer.helpMeWrite")}
                </MenuItem>
              ) : null}
            </>
          )}
        </MenuPopup>
      </Menu>
    ) : null;

  return {
    button,
    banners: [cleanup.banner, helper.banner].filter(
      (banner): banner is ComposerBannerStackItem => banner !== null,
    ),
    cleanUp: cleanup.start && cleanUp,
    helpMeWrite: helper.start && helpMeWrite,
  };
}
