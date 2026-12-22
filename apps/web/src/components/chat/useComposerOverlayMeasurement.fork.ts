import { type RefObject, useLayoutEffect } from "react";

import { observeResize } from "~/lib/observeResize";

/**
 * Publishes the composer overlay's height before paint: from zero for a new thread or composer
 * mount, then on every resize.
 *
 * Fork: moved out of ChatView.tsx because both effects suppress a React Compiler rule, which local
 * lint turns off for that file (vite.config.ts), so there the suppressions would count as unused.
 */
export function useComposerOverlayMeasurement({
  activeThreadKey,
  composerExpandedHeightRef,
  composerMounted,
  composerOverlayElement,
  composerReservedHeightRef,
  composerTimelineInsetRef,
  isDraftHeroState,
  publishComposerOverlayHeight,
  showScrollToBottom,
}: {
  activeThreadKey: string | null;
  composerExpandedHeightRef: RefObject<number>;
  composerMounted: boolean;
  composerOverlayElement: HTMLDivElement | null;
  composerReservedHeightRef: RefObject<number>;
  composerTimelineInsetRef: RefObject<number>;
  isDraftHeroState: boolean;
  /** Must be stable. */
  publishComposerOverlayHeight: (height: number) => void;
  showScrollToBottom: boolean;
}) {
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- measures the composer overlay element before paint for a new thread or composer mount
  useLayoutEffect(() => {
    if (!composerOverlayElement) return;
    composerTimelineInsetRef.current = 0;
    composerReservedHeightRef.current = 0;
    composerExpandedHeightRef.current = 0;
    publishComposerOverlayHeight(composerOverlayElement.getBoundingClientRect().height);
  }, [
    // oxlint-disable-next-line react/exhaustive-effect-dependencies -- A thread switch or a composer mount/unmount must re-measure the overlay for the new timeline.
    activeThreadKey,
    composerExpandedHeightRef,
    composerMounted,
    composerOverlayElement,
    composerReservedHeightRef,
    composerTimelineInsetRef,
    publishComposerOverlayHeight,
  ]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- observes the composer overlay element's size before paint and publishes its height
  useLayoutEffect(() => {
    if (!composerOverlayElement) return;

    const updateHeight = () => {
      publishComposerOverlayHeight(composerOverlayElement.getBoundingClientRect().height);
    };

    updateHeight();
    // The hero overlay fills the pane, so the composer's own growth only shows on its stack.
    const stack = isDraftHeroState
      ? composerOverlayElement.querySelector<HTMLElement>('[data-chat-composer-stack="true"]')
      : null;
    return observeResize(
      stack ? [composerOverlayElement, stack] : composerOverlayElement,
      updateHeight,
    );
  }, [
    composerOverlayElement,
    isDraftHeroState,
    publishComposerOverlayHeight,
    // oxlint-disable-next-line react/exhaustive-effect-dependencies -- The scroll-to-bottom button changes the overlay's height without resizing the observed node first.
    showScrollToBottom,
  ]);
}
