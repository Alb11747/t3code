import { threadListJumpRows } from "@t3tools/client-runtime/state/thread-list-report-folders";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  createThreadJumpHints,
  threadJumpHintLabels,
} from "@t3tools/client-runtime/thread-jump-hints";
import { THREAD_JUMP_KEYBINDING_COMMANDS } from "@t3tools/contracts/keybindings";
import { useSyncExternalStore } from "react";

import type { PendingNewTask } from "../../state/pending-new-tasks-model";
import type { ThreadListRowItem } from "../threads/threadList";
import {
  useHardwareKeyboardCommand,
  type HardwareKeyboardCommand,
} from "./hardwareKeyboardCommands";

type ThreadShortcutListItem = ThreadListRowItem | { readonly type: "list-show-more" };

export const threadJumpHints = createThreadJumpHints();

export function threadJumpIndex(command: HardwareKeyboardCommand) {
  return THREAD_JUMP_KEYBINDING_COMMANDS.findIndex((candidate) => candidate === command);
}

export function threadJumpTarget(
  items: ReadonlyArray<ThreadShortcutListItem>,
  command: HardwareKeyboardCommand,
) {
  const index = threadJumpIndex(command);
  if (index < 0) return null;
  const jumpItems = threadListJumpRows(items);
  const key = threadJumpHints.order(jumpItems.map((item) => item.key))[index];
  return jumpItems.find((item) => item.key === key) ?? null;
}

/**
 * Opens the row a thread jump shortcut names, and returns each row's hint by key while the jump
 * modifier is held, or null.
 */
export function useThreadJumpShortcuts(
  items: ReadonlyArray<ThreadShortcutListItem>,
  listVisible: boolean,
  onSelectThread: (thread: EnvironmentThreadShell) => void,
  onSelectPendingTask: (pendingTask: PendingNewTask) => void,
): ReadonlyMap<string, string> | null {
  const jumpToThread = (command: HardwareKeyboardCommand) => {
    const target = threadJumpTarget(items, command);
    if (!target) return false;
    if (target.type === "list-thread") onSelectThread(target.item.thread);
    else onSelectPendingTask(target.pendingTask);
    return true;
  };
  useHardwareKeyboardCommand(THREAD_JUMP_KEYBINDING_COMMANDS, jumpToThread);
  const hintsVisible = useSyncExternalStore(
    threadJumpHints.subscribe,
    threadJumpHints.getSnapshot,
    threadJumpHints.getSnapshot,
  );
  // A thread can cover the active list and still accept jumps. Only a visible list sets the badges.
  if (!listVisible || !hintsVisible) return null;
  return threadJumpHintLabels(
    threadJumpHints.order(threadListJumpRows(items).map((item) => item.key)),
    process.env.EXPO_OS === "ios" ? "ios" : "android",
  );
}
