/** Fork: Codex credit protection, and manual refresh for HTTP quota sources. */
import type {
  collectCodexCreditPolicies,
  collectHttpQuotaSources,
} from "@t3tools/shared/usageLimits";
import { formatCodexExpectedReset, formatDuration } from "@t3tools/shared/usageLimitsCopy";
import { useAtomValue } from "@effect/atom-react";
import { useGT, useLocale, useMessages } from "gt-react";
import { RefreshCwIcon } from "lucide-react";
import { useState } from "react";

import { useNowAfter } from "../../hooks/useDeadline";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { RedactedSensitiveText } from "../settings/RedactedSensitiveText";
import { Button } from "../ui/button";
import { Switch } from "../ui/switch";
import { QuotaReadAt } from "./QuotaReadAt.fork";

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

export function CodexCreditCards({ sources }: { readonly sources: readonly CodexCreditSource[] }) {
  return sources.map((source) => <CodexCreditProtection key={source.key} source={source} />);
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

/** When the quota was read, and its refresh button; upstream's card lists the windows. */
export function HttpQuotaControls({
  source,
  account,
  now,
}: {
  readonly source: HttpQuotaSource;
  readonly account: HttpQuotaAccount;
  readonly now: number;
}) {
  if (!account.readAt && !account.refreshable) return null;
  return (
    <div className="flex items-start justify-between gap-3">
      <div className="min-w-0">
        {account.readAt ? <QuotaReadAt readAt={account.readAt} now={now} /> : null}
      </div>
      {account.refreshable ? (
        <RefreshHttpQuota source={source} account={account} now={now} />
      ) : null}
    </div>
  );
}
