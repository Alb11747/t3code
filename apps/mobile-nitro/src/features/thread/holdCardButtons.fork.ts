import type { KeepWarmHoldActions } from "@t3tools/client-runtime/state/claudeKeepWarm";
import type { RunId } from "@t3tools/contracts/baseSchemas";
import type {
  ClaudeKeepWarmHold,
  ClaudeKeepWarmAction,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import { msg, type M } from "gt-i18n";

// Build the card's actions from one hold snapshot. An old Stop press must carry
// that run's identity all the way to the confirmation on the thread screen.
export function holdCardButtons(
  input: {
    readonly hold: ClaudeKeepWarmHold;
    readonly actions: KeepWarmHoldActions;
    readonly disabled: boolean;
    readonly canSet: boolean;
    readonly activeRunId: RunId;
    readonly pauseInMore: boolean;
    readonly onStop: (id: RunId) => void;
    readonly options: () => void;
    readonly act: (action: ClaudeKeepWarmAction) => void;
    readonly switchAccount: () => void;
    readonly more: (() => void) | null;
  },
  m: M,
) {
  const { hold, actions, act, options } = input;
  const buttons: { label: string; disabled: boolean; onPress: () => void }[] = [];
  const add = (label: string, press: () => void, disabled = input.disabled) => {
    buttons.push({
      label,
      disabled,
      onPress: () => {
        if (!disabled) press();
      },
    });
  };
  if (hold.released || hold.activeRelease) {
    if (actions.changeRunNow) add(m(msg("Change…")), options);
    add(m(msg("Turn off")), () => act("restore"));
  } else {
    const reset = actions.runNow?.kind === "until_reset" || actions.runNow?.untilReset === true;
    if (reset) add(m(msg("Run now")), () => act("release"));
    if (actions.runNow?.kind === "override")
      add(reset ? m(msg("Run now options")) : m(msg("Run now…")), options);
  }
  if (hold.released) return buttons;
  if (actions.switchAccount)
    add(m(msg("Switch account…")), input.switchAccount, input.disabled || !input.canSet);
  if (actions.allowFallback) add(m(msg("Allow fallback until reset")), () => act("stop_waiting"));
  if (actions.pause && !input.pauseInMore) add(m(msg("Pause until reset")), () => act("pause"));
  if (actions.stopTurn) add(m(msg("Stop turn")), () => input.onStop(input.activeRunId));
  if (input.more) add(m(msg("More")), input.more);
  return buttons;
}
