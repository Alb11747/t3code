import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { useAtomValue } from "@effect/atom-react";
import {
  CHATGPT_USAGE_URL,
  collectCodexCreditPolicies,
  collectHttpQuotaSources,
  collectLimitAccounts,
  collectLimitPools,
} from "@t3tools/shared/usageLimits";
import { T, useGT, useLocale, useMessages } from "gt-react";
import { AlertTriangleIcon, ExternalLinkIcon, RefreshCwIcon } from "lucide-react";
import { useState } from "react";

import { useNowAfter } from "../../hooks/useDeadline";
import { ensureLocalApi } from "../../localApi";
import { QuotaReadAt } from "./QuotaReadAt.fork";
import { RedactedSensitiveText } from "../settings/RedactedSensitiveText";
import { Button } from "../ui/button";
import { Switch } from "../ui/switch";
import { OpenAI } from "../Icons";
import { Alert, AlertTitle } from "../ui/alert";
import { HttpQuotaMatrix, UsageLimitPools } from "./UsageLimitMatrix.fork";
import { arrangeUsageLimits } from "@t3tools/shared/usageProviderOrder";
import {
  collectExternalUsageLinks,
  collectLimitNotices,
  formatCodexExpectedReset,
  formatDuration,
} from "@t3tools/shared/usageLimitsCopy";

// Shared with the thread details usage rows, which name pooled accounts by these chips.
export function accountInitials(email: string): string {
  const [local = "", domain = ""] = email.split("@");
  return `${local[0] ?? ""}${domain[0] ?? ""}`.toUpperCase() || "?";
}

function accountHue(email: string): number {
  let hash = 0;
  for (let index = 0; index < email.length; index += 1) {
    hash = (hash * 31 + email.charCodeAt(index)) | 0;
  }
  return Math.abs(hash) % 360;
}

export function AccountChip({ email }: { readonly email: string }) {
  const hue = accountHue(email);
  const gt = useGT();
  return (
    <span
      role="img"
      aria-label={gt`Account ${{ initials: accountInitials(email) }}`}
      className="inline-flex size-4 shrink-0 items-center justify-center rounded-full text-3xs leading-none font-semibold"
      style={{ backgroundColor: `oklch(0.85 0.08 ${hue})`, color: `oklch(0.35 0.1 ${hue})` }}
    >
      {accountInitials(email)}
    </span>
  );
}

type CodexCreditSource = ReturnType<typeof collectCodexCreditPolicies>[number];

function CodexCreditProtection({ source }: { readonly source: CodexCreditSource }) {
  const command = serverEnvironment.setCodexCreditProtection;
  const allowed = useAtomValue(command.permissionAtom(source.environmentId));
  const update = useAtomCommand(command);
  const [busy, setBusy] = useState(false);
  const gt = useGT();
  const locale = useLocale();
  const m = useMessages();
  const label = gt`Require permission to spend credits on this hub`;
  const change = async (enabled: boolean) => {
    setBusy(true);
    await update({
      environmentId: source.environmentId,
      input: { sourceId: source.id, enabled },
    }).finally(() => setBusy(false));
  };
  return (
    <section className="space-y-3 rounded-xl border p-4">
      <h2 className="text-sm font-medium">{source.label}</h2>
      <div className="flex items-center justify-between gap-3">
        <div>
          <div className="text-sm">{label}</div>
          <div className="text-xs text-muted-foreground">
            {gt`Applies to every client that routes through this hub.`}
          </div>
        </div>
        <Switch
          aria-label={label}
          checked={source.policy.enabled}
          disabled={!allowed || busy}
          onCheckedChange={(enabled) => void change(enabled)}
        />
      </div>
      {source.policy.expected_resets.map((reset) => (
        <div
          key={`${reset.account ?? ""}:${reset.window}`}
          className="flex flex-wrap items-baseline gap-x-2 text-sm text-muted-foreground"
        >
          <span>{formatCodexExpectedReset(reset, locale, m)}</span>
          {reset.account === undefined ? (
            <span>{gt`All Codex accounts`}</span>
          ) : (
            <RedactedSensitiveText
              value={reset.account}
              ariaLabel={gt`Toggle account label visibility`}
              revealTooltip={gt`Click to reveal account`}
              hideTooltip={gt`Click to hide account`}
              className="max-w-full truncate"
            />
          )}
        </div>
      ))}
    </section>
  );
}

type HttpQuotaSource = ReturnType<typeof collectHttpQuotaSources>[number];
type HttpQuotaAccount = NonNullable<HttpQuotaSource["quotaAccounts"]>[number];

function RefreshHttpQuota({
  source,
  account,
  now,
}: {
  readonly source: HttpQuotaSource;
  readonly account: HttpQuotaAccount;
  readonly now: number;
}) {
  const command = serverEnvironment.refreshHttpQuota;
  const allowed = useAtomValue(command.permissionAtom(source.environmentId));
  const refresh = useAtomCommand(command, { reportFailure: false });
  const [busy, setBusy] = useState(false);
  const [retryAt, setRetryAt] = useState(0);
  const [status, setStatus] = useState<string | null>(null);
  const gt = useGT();
  const m = useMessages();
  const until = Math.max(retryAt, Date.parse(account.refreshAfter ?? "") || 0);

  const clock = Math.max(now, useNowAfter(until || null));

  if (!allowed) return null;
  const run = async () => {
    setBusy(true);
    setStatus(null);
    const result = await refresh({
      environmentId: source.environmentId,
      input: { sourceId: source.id, accountId: account.id },
    });
    setBusy(false);
    if (result._tag !== "Success") {
      setStatus(gt`Could not refresh quota.`);
    } else if (result.value.outcome === "busy") {
      setStatus(gt`A quota refresh is already running.`);
    } else if (result.value.outcome === "rate-limited") {
      const next = Date.parse(result.value.retryAt ?? "");
      if (Number.isFinite(next)) setRetryAt(next);
      else setStatus(gt`Quota refresh limit reached.`);
    }
  };
  const message =
    until > clock ? gt`Refresh available in ${{ time: formatDuration(until - clock, m) }}` : status;
  return (
    <div className="flex flex-col items-end gap-1">
      <Button
        size="xs"
        variant="outline"
        disabled={busy || until > clock}
        onClick={() => void run()}
      >
        <RefreshCwIcon aria-hidden="true" />
        {busy ? gt`Refreshing…` : gt`Refresh`}
      </Button>
      {message ? (
        <p className="text-right text-xs text-muted-foreground" role="status">
          {message}
        </p>
      ) : null}
    </div>
  );
}

function HttpQuotaSourceCard({
  source,
  now,
}: {
  readonly source: HttpQuotaSource;
  readonly now: number;
}) {
  return (
    <section className="space-y-3 rounded-xl border p-4">
      <h2 className="text-sm font-medium">{source.label}</h2>
      {source.quotaAccounts?.map((account) => (
        <div key={account.id} className="space-y-1">
          <div className="flex items-start justify-between gap-3">
            <div className="min-w-0">
              <h3 className="text-sm font-medium">{account.label}</h3>
              {account.readAt ? <QuotaReadAt readAt={account.readAt} now={now} /> : null}
            </div>
            {account.refreshable ? (
              <RefreshHttpQuota source={source} account={account} now={now} />
            ) : null}
          </div>
          {account.windows.length ? (
            <HttpQuotaMatrix
              label={account.label}
              windows={account.windows}
              providerInstanceId={account.providerInstanceId}
              now={now}
            />
          ) : null}
        </div>
      ))}
    </section>
  );
}

type ExternalUsageLink = ReturnType<typeof collectExternalUsageLinks>[number];

function ExternalUsageMessage({ link }: { readonly link: ExternalUsageLink }) {
  return link.url === CHATGPT_USAGE_URL ? (
    <T>
      T3 Code cannot show limits for ChatGPT connections. View your usage in ChatGPT, or use a Codex
      CLI subscription login to see limits here.
    </T>
  ) : (
    (link.message ?? null)
  );
}

function ManageUsageButton({ link }: { readonly link: ExternalUsageLink }) {
  const gt = useGT();
  return (
    <Button
      variant="ghost-muted"
      size="xs"
      onClick={() => void ensureLocalApi().shell.openExternal(link.url)}
    >
      {gt`Manage usage`}
      <ExternalLinkIcon className="size-3.5" aria-hidden="true" />
    </Button>
  );
}

export function UsageLimitsPooled({
  presentations,
  hiddenDrivers,
  now,
}: {
  readonly presentations: Parameters<typeof collectLimitAccounts>[0];
  /** Fork: providers filtered out; their quota cards stay hidden even with no pool to replace. */
  readonly hiddenDrivers?: ReadonlySet<string>;
  readonly now: number;
}) {
  const m = useMessages();
  const pools = collectLimitPools(collectLimitAccounts(presentations), now);
  const quotaSources = collectHttpQuotaSources(presentations);
  const arranged = arrangeUsageLimits(pools, quotaSources, presentations);
  const providerQuotaSources = arranged.providerQuotaSources.filter(
    ({ driver }) => !hiddenDrivers?.has(driver),
  );
  const codexCreditSources = collectCodexCreditPolicies(presentations);
  const notices = collectLimitNotices(presentations, m);
  const externalLinks = collectExternalUsageLinks(presentations, m);
  return (
    <div className="flex flex-col gap-8">
      {arranged.pools.length === 0 &&
      notices.length === 0 &&
      externalLinks.length === 0 &&
      providerQuotaSources.length === 0 &&
      arranged.otherQuotaSources.length === 0 &&
      codexCreditSources.length === 0 ? (
        <p className="text-sm text-muted-foreground">
          <T>No provider on the selected environments reports subscription limits.</T>
        </p>
      ) : null}
      <UsageLimitPools
        pools={arranged.pools}
        inserts={providerQuotaSources.map(({ source, driver }) => ({
          key: source.key,
          driver,
          node: <HttpQuotaSourceCard source={source} now={now} />,
        }))}
        environmentIds={[...presentations.keys()]}
        now={now}
      />
      {codexCreditSources.map((source) => (
        <CodexCreditProtection key={source.key} source={source} />
      ))}
      {arranged.otherQuotaSources.map((source) => (
        <HttpQuotaSourceCard key={source.key} source={source} now={now} />
      ))}
      {externalLinks.map((link) => (
        <section
          key={`${link.driver}:${link.url}`}
          className="flex flex-wrap items-center justify-between gap-3 rounded-xl border p-4"
        >
          <div className="flex min-w-0 flex-1 items-center gap-3">
            {link.url === CHATGPT_USAGE_URL ? (
              <OpenAI className="size-5 shrink-0" aria-hidden="true" />
            ) : null}
            <div className="min-w-0 space-y-1">
              <h2 className="text-sm font-medium">{link.label}</h2>
              <p className="text-xs break-words text-muted-foreground">
                {link.accounts.join(", ")}
              </p>
              <p className="max-w-xl text-xs text-muted-foreground empty:hidden">
                <ExternalUsageMessage link={link} />
              </p>
            </div>
          </div>
          <ManageUsageButton link={link} />
        </section>
      ))}
      <LimitNotices notices={notices} />
    </div>
  );
}

function LimitNotices({ notices }: { readonly notices: readonly string[] }) {
  if (notices.length === 0) return null;
  return (
    <Alert variant="warning" controlAlignment="first-line">
      <AlertTriangleIcon />
      {notices.map((notice) => (
        <AlertTitle key={notice} className="break-words">
          {notice}
        </AlertTitle>
      ))}
    </Alert>
  );
}
