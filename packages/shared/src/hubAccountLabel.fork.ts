import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";

/**
 * Fork: the short name the account chip and thread notices give a CLI Proxy hub account. Server
 * and clients share it, so a notice in thread history names an account as the chip does.
 */
type AccountNaming = Pick<UsageLimitSourceAccount, "email" | "routerAlias" | "id" | "plan">;

const accountFullName = (account: AccountNaming) =>
  account.email ?? account.routerAlias ?? account.id;

/** "work" for work@example.com; the router alias when the hub lists no email. */
function accountShortName(account: AccountNaming): string {
  const label = accountFullName(account);
  const at = label.indexOf("@");
  return at > 0 ? label.slice(0, at) : label;
}

/** "Max 20x" for "Claude Max 20x"; nothing for a plan that names no tier. */
export function accountPlanTier(account: Pick<AccountNaming, "plan">): string | undefined {
  const tier = account.plan?.replace(/^(Claude|ChatGPT)\s+/i, "").trim();
  return tier && !/^subscription$/i.test(tier) ? tier : undefined;
}

/** Among `peers`, two addresses that share a name (a@x.com, a@y.com) keep their domains. */
export function accountShortLabel(
  account: AccountNaming,
  peers: ReadonlyArray<AccountNaming> = [],
): string {
  const short = accountShortName(account);
  const shared = peers.some((peer) => peer.id !== account.id && accountShortName(peer) === short);
  const name = shared ? accountFullName(account) : short;
  const tier = accountPlanTier(account);
  return tier ? `${name} (${tier})` : name;
}
