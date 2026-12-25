import { mSource as m, msg } from "gt-react-native";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import {
  accountChangeMessage,
  createAccountSendGuard,
  mayRouteThroughHub,
} from "@t3tools/client-runtime/thread-account-guard";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ThreadAccountRequestKind } from "@t3tools/contracts/threadAccount.fork";
import * as AsyncResult from "effect/reactivity/AsyncResult";

import * as Dialog from "../components/ui/Dialog";
import { scopedThreadKey } from "../lib/scopedEntities";
import { appAtomRegistry } from "./atom-registry";
import { serverEnvironment } from "./server";

/**
 * Fork: mobile has no account chip, so a send stops once when it would move the conversation off
 * the account it is on now; the next press sends. Shares the web composer's guard logic.
 */
const guard = createAccountSendGuard({
  now: () => Date.now(),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
});

export function noteThreadAccountChange(environmentId: EnvironmentId, threadId: ThreadId) {
  guard.noteOwnChange(scopedThreadKey(environmentId, threadId));
}

export async function confirmThreadAccountForSend(input: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly modelSelection: ModelSelection;
  /** Whether the thread routes through a hub, else judged from its provider; others skip the check. */
  readonly routed?: boolean;
  readonly provider?: ServerProvider;
  readonly kind: ThreadAccountRequestKind;
}): Promise<boolean> {
  if (!(input.routed ?? mayRouteThroughHub(input.provider))) return true;
  const target = { threadId: input.threadId, modelSelection: input.modelSelection };
  const decision = await guard.check({
    threadKey: scopedThreadKey(input.environmentId, input.threadId),
    kind: input.kind,
    shown: "current",
    readFresh: async () => {
      const result = await runAtomCommand(
        appAtomRegistry,
        serverEnvironment.checkThreadAccountPreview,
        { environmentId: input.environmentId, input: { ...target, kind: input.kind, fresh: true } },
        { reportFailure: false },
      );
      return result._tag === "Success" ? result.value : undefined;
    },
  });
  if (decision.send) return true;
  // Names come from the thread settings' account list when it has been read.
  const state = AsyncResult.getOrElse(
    appAtomRegistry.get(
      serverEnvironment.threadAccountState({ environmentId: input.environmentId, input: target }),
    ),
    () => null,
  );
  Dialog.alert(
    input.kind === "compaction" ? m(msg("Compaction moves accounts")) : m(msg("Account changes")),
    accountChangeMessage({ accounts: state?.accounts ?? [], ...decision, kind: input.kind }, m),
  );
  return false;
}
