import { create } from "zustand";

/**
 * Connects the jump's entry points (command palette, keybinding) to the
 * timeline that owns the list. The timeline publishes whether its thread has
 * an unread boundary and consumes requests addressed to that thread.
 */
export const useUnreadJumpStore = create<{
  readonly availableThreadKey: string | null;
  readonly request: { readonly threadKey: string; readonly nonce: number } | null;
  /** "Mark unread from here" on the shown thread: its line moves at once, without a reopen. */
  readonly anchorRequest: { readonly threadKey: string; readonly anchorAt: string } | null;
}>()(() => ({ availableThreadKey: null, request: null, anchorRequest: null }));

export function requestUnreadAnchor(threadKey: string, anchorAt: string) {
  useUnreadJumpStore.setState({ anchorRequest: { threadKey, anchorAt } });
}

export function setUnreadJumpAvailable(threadKey: string, available: boolean) {
  useUnreadJumpStore.setState((state) =>
    available
      ? state.availableThreadKey === threadKey
        ? state
        : { availableThreadKey: threadKey }
      : state.availableThreadKey === threadKey
        ? { availableThreadKey: null }
        : state,
  );
}

/** Returns false when the thread has nothing to jump to, so a shortcut can fall through. */
export function requestUnreadJump(threadKey: string): boolean {
  if (useUnreadJumpStore.getState().availableThreadKey !== threadKey) return false;
  useUnreadJumpStore.setState((state) => ({
    request: { threadKey, nonce: (state.request?.nonce ?? 0) + 1 },
  }));
  return true;
}
