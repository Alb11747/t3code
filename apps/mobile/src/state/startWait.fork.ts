import { useAtomValue } from "@effect/atom-react";
import { startWaitLabel } from "@t3tools/client-runtime/state/claudeKeepWarm";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { formatUpcomingTime } from "@t3tools/client-runtime/state/upcomingTime";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import * as Atom from "effect/reactivity/Atom";
import { useMessages } from "gt-react-native";

import { environmentThreadShells } from "./threads";

const NO_THREAD_SHELL_ATOM = Atom.make<EnvironmentThreadShell | null>(null);

/** Fork: why the thread's run has not started, with reason and time; re-renders only when it changes. */
export function useStartWaitLabel(threadRef: ScopedThreadRef | null): string | null {
  const m = useMessages();
  return useAtomValue(
    threadRef === null ? NO_THREAD_SHELL_ATOM : environmentThreadShells.threadShellAtom(threadRef),
    (thread) =>
      thread === null
        ? null
        : startWaitLabel(thread.source, m, (iso) => formatUpcomingTime(iso, Date.now(), m)),
  );
}
