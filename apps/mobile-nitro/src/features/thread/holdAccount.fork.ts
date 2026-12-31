import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  accountChangeMessage,
  holdAccountMove,
  createAccountSendGuard,
} from "@t3tools/client-runtime/thread-account-guard";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  type ThreadAccountChoice,
  type ThreadAccountState,
} from "@t3tools/contracts/threadAccount.fork";
import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { msg } from "gt-i18n";

import { m } from "../../i18n/messages.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { serverEnvironment } from "../../state/server.ts";
import { chooseOption, confirmAlert, showAlert } from "../../ui/uikit.ts";

export function holdAccountsAtom(thread: EnvironmentThreadShell) {
  return serverEnvironment.threadAccountState({
    environmentId: thread.environmentId,
    input: { threadId: thread.id, modelSelection: thread.modelSelection },
  });
}

export function useHoldAccounts(thread: EnvironmentThreadShell) {
  const result = useAtomValue(holdAccountsAtom(thread));
  return AsyncResult.getOrElse(result, () => (result._tag === "Initial" ? undefined : null));
}

const guard = createAccountSendGuard({
  now: () => Date.now(),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
});

export function noteHoldAccountChange(threadRef: ScopedThreadRef) {
  guard.noteOwnChange(scopedThreadKey(threadRef));
}

export async function confirmHoldCompaction(
  thread: EnvironmentThreadShell,
  threadRef: ScopedThreadRef,
  accounts: ThreadAccountState | undefined,
) {
  if (accounts === null) return true;
  const decision = await guard.check({
    threadKey: scopedThreadKey(threadRef),
    kind: "compaction",
    shown: "current",
    readFresh: async () => {
      const result = await runAtomCommand(
        appAtomRegistry,
        serverEnvironment.checkThreadAccountPreview,
        {
          environmentId: thread.environmentId,
          input: {
            threadId: thread.id,
            modelSelection: thread.modelSelection,
            kind: "compaction",
            fresh: true,
          },
        },
        { reportFailure: false },
      );
      return result._tag === "Success" ? result.value : undefined;
    },
  });
  if (decision.send) return true;
  void showAlert(
    m(msg("Compaction moves accounts")),
    accountChangeMessage(
      {
        ...decision,
        accounts: accounts?.accounts ?? [],
        kind: "compaction",
      },
      m,
    ),
  );
  return false;
}

export async function chooseHoldAccount(
  targets: readonly UsageLimitSourceAccount[],
  owner: string | null,
  compact: boolean,
  choice: ThreadAccountChoice | null,
) {
  const current = choice?.account ?? null;
  const accounts = targets.flatMap(({ routerAlias, email }) =>
    routerAlias === undefined
      ? []
      : [
          {
            alias: routerAlias,
            title: email ?? routerAlias,
            selected: !compact && current === routerAlias,
          },
        ],
  );
  const choices = compact
    ? accounts
    : [{ alias: null, title: m(msg("Automatic")), selected: current === null }, ...accounts];
  const title = compact ? m(msg("Compact and switch…")) : m(msg("Switch account…"));
  const selected = choices[await chooseOption(title, choices)];
  if (!selected || selected.selected) return;
  const target = () => ({
    ...selected,
    move: holdAccountMove(choice, selected.alias, compact, Date.now()),
  });
  if (selected.alias === null) return target();
  const confirmed = await confirmAlert({
    title: m(msg`Switch this thread to ${{ account: selected.title }}?`),
    message: [
      compact
        ? m(msg("Compacts on the warm account, so the new one writes only the summary."))
        : m(
            msg(
              "Switching writes the whole context again on the new account, which uses much more quota.",
            ),
          ),
      owner !== null && owner !== selected.alias
        ? m(
            msg(
              "The new account cannot use the previous account’s thinking, so it will be dropped.",
            ),
          )
        : null,
    ]
      .filter(Boolean)
      .join(" "),
    confirmTitle: compact ? m(msg("Compact first")) : m(msg("Switch account")),
  });
  return confirmed ? target() : undefined;
}
