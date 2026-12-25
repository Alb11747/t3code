import { useAtomValue } from "@effect/atom-react";
import { startWaitLabel } from "@t3tools/client-runtime/state/claudeKeepWarm";
import { formatUpcomingTime } from "@t3tools/client-runtime/state/upcomingTime";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";

import { useMessages } from "../i18n/messages.ts";
import { environmentThreadShells } from "./threads.ts";

/** Fork: why the thread's run has not started, with reason and time; re-renders only when it changes. */
export function useStartWaitLabel(threadRef: ScopedThreadRef): string | null {
  const m = useMessages();
  return useAtomValue(environmentThreadShells.threadShellAtom(threadRef), (thread) =>
    thread === null
      ? null
      : startWaitLabel(thread.source, m, (iso) => formatUpcomingTime(iso, Date.now(), m)),
  );
}
