import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS,
  threadAccountChoiceStalls,
  type ThreadAccountChoice,
  type ThreadAccountPreview,
  type ThreadAccountRequestKind,
} from "@t3tools/contracts/threadAccount.fork";
import { accountShortLabel } from "@t3tools/shared/hubAccountLabel";
import { mSource, msg, type M } from "gt-i18n";

/**
 * Fork: the check before a send that the CLI Proxy account the composer showed is still where
 * the request goes. Web and mobile share it; each renders the warning its own way.
 */

const COMPACT_COMMAND = /^\/compact(?:\s|$)/i;

/**
 * Whether the provider can route through a CLI Proxy hub, as the server decides: a gateway endpoint,
 * or usage that is unsupported without an API key. Other providers skip the check before a send.
 */
export function mayRouteThroughHub(
  provider: Pick<ServerProvider, "auth" | "usageLimits"> | undefined,
): boolean {
  return (
    provider !== undefined &&
    (provider.auth.type === "customEndpoint" ||
      (provider.usageLimits?.unavailable?.reason === "unsupported" &&
        provider.auth.type !== "apiKey"))
  );
}

/**
 * Whether a send joins the running turn, which skips the account check because it reuses the
 * turn's requests. A steer to another instance starts a new turn there, so it is checked, as is a
 * steer whose running run is not loaded.
 */
export function sendJoinsRunningTurn(input: {
  readonly steers: boolean;
  readonly runs: ReadonlyArray<{
    readonly id: string;
    readonly providerInstanceId: ProviderInstanceId;
  }>;
  readonly activeRunId: string | null | undefined;
  readonly selectedInstanceId: ProviderInstanceId;
}): boolean {
  return (
    input.steers &&
    input.runs.find((run) => run.id === input.activeRunId)?.providerInstanceId ===
      input.selectedInstanceId
  );
}

/** A typed `/compact`, or a message that compacts first, runs after a compaction. */
export function accountRequestKind(input: {
  readonly text: string;
  readonly compactsFirst: boolean;
}): ThreadAccountRequestKind {
  return input.compactsFirst || COMPACT_COMMAND.test(input.text.trim()) ? "compaction" : "next";
}

/** The account a preview names, unless an older router answered for another request kind. */
export function previewAccount(
  preview: ThreadAccountPreview | null | undefined,
): RouterAccountAlias | null {
  return preview && !preview.approximate ? preview.account : null;
}

/** An explicit switch carries the effective wait setting, even when deferred until after compaction. */
export function holdAccountMove(
  choice: ThreadAccountChoice | null,
  account: RouterAccountAlias | null,
  compactFirst: boolean,
  now: number,
) {
  return {
    account,
    stall: account !== null && choice !== null && threadAccountChoiceStalls(choice, now),
    ...(compactFirst && account !== null
      ? { compactFirst: true, requireCompaction: true as const }
      : {}),
  };
}

/** The switch and both confirmation actions must agree after a temporary pause expires. */
export function accountMovePolicy(
  choice: { readonly stall: boolean } | null,
  resumed: boolean,
  set: (account: RouterAccountAlias | null, wait: boolean, compactFirst: boolean) => void,
) {
  const waits = choice !== null && (choice.stall || resumed);
  return {
    waits,
    move: (account: RouterAccountAlias | null, compactFirst = false) =>
      set(account, waits, compactFirst),
  };
}

/**
 * Whether moving the conversation to `account` asks first: its context is large and another account
 * has it cached, so the move writes all of it again. Until the first preview arrives the warm
 * account is not known, so it asks too. A preview read as null is a hub that cannot tell.
 */
export function accountMoveNeedsConfirm(input: {
  readonly contextTokens: number | null;
  /** The preview query, whose `data` is null both before it has read and on such a hub. */
  readonly preview: { readonly data: ThreadAccountPreview; readonly isSuccess: boolean };
  readonly account: RouterAccountAlias;
}): boolean {
  const { contextTokens, account } = input;
  const { data } = input.preview;
  if (contextTokens === null || contextTokens < THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS) {
    return false;
  }
  // A timed-out preview also resolves successfully with null.
  if (data === null) return true;
  const warm = data.current;
  return warm !== null && warm !== account;
}

type AccountNaming = Parameters<typeof accountShortLabel>[0];

export function accountChangeMessage(
  input: {
    readonly accounts: ReadonlyArray<AccountNaming>;
    readonly from: RouterAccountAlias;
    readonly to: RouterAccountAlias;
    readonly kind: ThreadAccountRequestKind;
  },
  resolve: M = mSource,
): string {
  const name = (alias: RouterAccountAlias) => {
    const account = input.accounts.find((candidate) => candidate.routerAlias === alias);
    return account ? accountShortLabel(account, input.accounts) : alias;
  };
  const from = name(input.from);
  const to = name(input.to);
  return input.kind === "compaction"
    ? resolve(
        msg`After compacting, this thread will now continue on ${{ to }}, not ${{ from }}. Press again to confirm.`,
      )
    : resolve(msg`This will now use ${{ to }}, not ${{ from }}. Send again to confirm.`);
}

export type AccountSendCheck =
  | { readonly send: true }
  | { readonly send: false; readonly from: RouterAccountAlias; readonly to: RouterAccountAlias };

/** A send goes ahead unless both the shown and the fresh account are known and differ. */
function accountSendDecision(
  shown: RouterAccountAlias | null,
  fresh: ThreadAccountPreview | null | undefined,
): AccountSendCheck {
  const to = previewAccount(fresh);
  return shown === null || to === null || to === shown
    ? { send: true }
    : { send: false, from: shown, to };
}

// The user's own pick changes the route before the chip's preview catches up, and a press soon
// after a warning is the confirmation it asked for, whatever the router answers meanwhile.
const CONFIRM_GRACE_MS = 30_000;
// Sending is never held on the router for longer than this.
const ACCOUNT_CHECK_BUDGET_MS = 1_500;

export function createAccountSendGuard(options: {
  readonly now: () => number;
  /** Resolves after `ms`; the check gives up on the router then and lets the send through. */
  readonly sleep: (ms: number) => Promise<void>;
}) {
  const ownChangeAt = new Map<string, number>();
  const warnedAt = new Map<string, number>();
  const recent = (at: number | undefined) =>
    at !== undefined && options.now() - at < CONFIRM_GRACE_MS;
  return {
    /** The user picked an account (or Automatic) for the thread. */
    noteOwnChange(threadKey: string) {
      ownChangeAt.set(threadKey, options.now());
    },
    async check(input: {
      readonly threadKey: string;
      readonly kind: ThreadAccountRequestKind;
      /**
       * What the chip showed when the user pressed send; `current` where no chip shows one, so a
       * send that would move the conversation off its account is the surprise.
       */
      readonly shown: RouterAccountAlias | null | "current";
      /** A fresh preview; any failure counts as unknown. */
      readonly readFresh: () => Promise<ThreadAccountPreview | null | undefined>;
    }): Promise<AccountSendCheck> {
      const slot = `${input.threadKey}\n${input.kind}`;
      if (
        input.shown === null ||
        recent(ownChangeAt.get(input.threadKey)) ||
        recent(warnedAt.get(slot))
      ) {
        return { send: true };
      }
      const fresh = await Promise.race([
        input.readFresh().catch(() => undefined),
        options.sleep(ACCOUNT_CHECK_BUDGET_MS).then(() => undefined),
      ]);
      const decision = accountSendDecision(
        input.shown === "current" ? (fresh?.current ?? null) : input.shown,
        fresh,
      );
      if (!decision.send) warnedAt.set(slot, options.now());
      return decision;
    },
  };
}

export type AccountSendGuard = ReturnType<typeof createAccountSendGuard>;
