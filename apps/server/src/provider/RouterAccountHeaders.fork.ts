import type { ProviderAdapterV2RuntimePolicy } from "@t3tools/provider-core/server/ProviderAdapter";

/**
 * Fork: the request headers that tell the quota router a thread's account choice (router rule
 * `account-choice`). T3 owns the choice; the router keeps no pins and compares versions with the
 * temporary overrides T3 writes on a change (see ThreadAccountRouting.fork.ts). Routers that do not
 * read them ignore them.
 */
export type RouterAccount = NonNullable<ProviderAdapterV2RuntimePolicy["routerAccount"]>;

const ROUTER_THREAD_HEADER = "X-T3-Thread-Id";
const ROUTER_ACCOUNT_HEADER = "X-T3-Account";
const ROUTER_ACCOUNT_WAIT_HEADER = "X-T3-Account-Wait";
const ROUTER_ACCOUNT_WAIT_AFTER_HEADER = "X-T3-Account-Wait-After";
const ROUTER_ACCOUNT_VERSION_HEADER = "X-T3-Account-Version";

/** Name/value pairs in a stable order; empty without a policy (not behind a router hub). */
export function routerAccountHeaders(
  routerAccount: RouterAccount | undefined,
): ReadonlyArray<readonly [string, string]> {
  if (routerAccount === undefined) return [];
  const headers: Array<readonly [string, string]> = [
    [ROUTER_THREAD_HEADER, routerAccount.threadId],
  ];
  if (routerAccount.version !== undefined) {
    headers.push([ROUTER_ACCOUNT_VERSION_HEADER, String(Math.trunc(routerAccount.version))]);
  }
  if (routerAccount.account !== undefined) {
    const wait = routerAccount.wait === true;
    headers.push([ROUTER_ACCOUNT_HEADER, routerAccount.account]);
    headers.push([ROUTER_ACCOUNT_WAIT_HEADER, wait ? "1" : "0"]);
    if (!wait && routerAccount.waitAfter !== undefined) {
      headers.push([ROUTER_ACCOUNT_WAIT_AFTER_HEADER, String(Math.trunc(routerAccount.waitAfter))]);
    }
  }
  return headers;
}
