import { useAtomValue } from "@effect/atom-react";
import { createPendingThreadOrderHold } from "@t3tools/client-runtime/state/thread-order-hold";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { mobilePreferencesAtom } from "./preferences";
import * as Atom from "effect/reactivity/Atom";

import { appAtomRegistry } from "./atom-registry";
import { environmentServerConfigsAtom } from "./server";
import { steadyNavigationThreadShellsAtom } from "./threads";
import { queuedThreadKeysAtom } from "./use-thread-outbox";

export const threadArrangementOpenAtom = Atom.make(false).pipe(Atom.keepAlive);

export const foldLeadWorkersAtom = Atom.make((get) => {
  const prefs = get(mobilePreferencesAtom);
  return AsyncResult.isSuccess(prefs) && prefs.value.threadListReportFoldersEnabled !== false;
});

export const threadDropBusyAtom = Atom.make(false).pipe(Atom.keepAlive);

export const { pendingThreadOrderAtom, getPendingThreadOrder, beginPendingThreadOrder } =
  createPendingThreadOrderHold({
    registry: appAtomRegistry,
    threadsAtom: steadyNavigationThreadShellsAtom,
    serverConfigsAtom: environmentServerConfigsAtom,
    queuedThreadKeysAtom,
    foldLeadWorkersAtom,
    label: "mobile:pending-thread-order",
  });

export function usePendingThreadOrder() {
  return useAtomValue(pendingThreadOrderAtom);
}
