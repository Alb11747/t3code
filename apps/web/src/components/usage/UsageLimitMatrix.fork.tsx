/**
 * Fork: pooled subscription limits as one bar per limit window. Each account is a slice whose
 * length is its plan weight (the same weight the pooled total uses) and whose fill is what it
 * has left; every slice opens the shared detail card (plan, credits, pace, reset-credit redeem).
 */
import {
  type EnvironmentId,
  ProviderDriverKind,
  type ServerProviderUsageWindow,
} from "@t3tools/contracts";
import { accountPlanTier } from "@t3tools/shared/hubAccountLabel";
import { orderByUsageDriver } from "@t3tools/shared/usageProviderOrder";
import {
  compareUsageWindowKinds,
  displayLimitWindows,
  groupHttpQuotaWindows,
  type LimitAccount,
  type LimitPool,
  type LimitPoolMember,
  type LimitPoolWindow,
  paceRemainingPercent,
  remainingPercent,
  type ResetCreditChoice,
} from "@t3tools/shared/usageLimits";
import {
  cursorUsageWindowDetails,
  formatDuration,
  formatResetsIn,
  formatUsageCredits,
  formatCodexPrimedReset,
  poolCapacityNote,
  resetCreditChoices,
} from "@t3tools/shared/usageLimitsCopy";
import type { Popover as PopoverPrimitive } from "@base-ui/react/popover";
import { normalizeProviderAccentColor } from "@t3tools/client-runtime/state/provider-instance-display";
import { T, Var, part, plural, useGT, useLocale, useMessages } from "gt-react";
import { RotateCwIcon, TicketIcon } from "lucide-react";
import {
  createContext,
  type CSSProperties,
  Fragment,
  type ReactNode,
  type RefObject,
  use,
  useId,
  useLayoutEffect,
  useRef,
  useState,
} from "react";

import { usePrimarySettings } from "../../hooks/useSettings";
import { cn } from "../../lib/utils";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { ProviderInstanceIcon } from "../chat/ProviderInstanceIcon";
import { providerClients } from "../settings/providerDriverMeta";
import { RedactedSensitiveText } from "../settings/RedactedSensitiveText";
import { Button } from "../ui/button";
import { Popover, PopoverCreateHandle, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { barColor, PaceIcon, ResetCreditDialog, usePaceMark, useResetCredit } from "./UsageLimits";

const providerLabel = (driver: LimitAccount["driver"]) =>
  providerClients.get(driver)?.label ?? String(driver);

/** "Max 5x" for "Claude Max 5x", "Pro 200" for "Pro 200 Subscription". */
const planTier = (account: LimitAccount) =>
  accountPlanTier(account)?.replace(/\s+subscription$/i, "");

/**
 * The name a person would call the account: its own display name, else the part of its email
 * before the `@`. Full addresses stay behind the card's reveal control, so names two accounts
 * share add where they sign in, then an ordinal ordered by account key so it never follows
 * rows that re-sort as resets move.
 */
function limitAccountNames(accounts: readonly LimitAccount[]): ReadonlyMap<string, string> {
  const base = (account: LimitAccount) => {
    const provider = providerLabel(account.driver);
    const custom =
      account.displayName && account.displayName.toLowerCase() !== provider.toLowerCase()
        ? account.displayName
        : null;
    const at = account.email?.indexOf("@") ?? -1;
    const local = at > 0 ? account.email!.slice(0, at) : undefined;
    return custom ?? local ?? provider;
  };
  const count = (names: readonly string[], name: string) =>
    names.filter((other) => other === name).length;
  const first = accounts.map(base);
  const second = accounts.map((account, index) => {
    const name = first[index]!;
    const where = account.environments[0]?.label ?? account.sourceLabel;
    return count(first, name) > 1 && where ? `${name} · ${where}` : name;
  });
  const byKey = accounts
    .map((account, index) => ({ key: account.key, name: second[index]! }))
    .toSorted((left, right) => left.key.localeCompare(right.key));
  return new Map(
    accounts.map((account, index) => {
      const name = second[index]!;
      if (count(second, name) === 1) return [account.key, name];
      const nth = byKey
        .filter((other) => other.name === name)
        .findIndex((other) => other.key === account.key);
      return [account.key, `${name} (${nth + 1})`];
    }),
  );
}

type CellPayload = {
  readonly account: LimitAccount;
  readonly name: string;
  readonly window: LimitPoolMember["window"];
  readonly reset: LimitPoolWindow["resets"][number] | undefined;
  readonly pooled: boolean;
  readonly redeem: ResetCredit | null;
};

/** Every cell on the page shares one popover, so moving between cells moves it. */
const CellPopoverContext = createContext<ReturnType<
  typeof PopoverCreateHandle<CellPayload>
> | null>(null);

function DetailRow({ label, children }: { readonly label: string; readonly children: ReactNode }) {
  return (
    <div className="grid grid-cols-[4.5rem_minmax(0,1fr)] gap-x-3">
      <span className="text-muted-foreground">{label}</span>
      <span className="min-w-0 text-foreground tabular-nums">{children}</span>
    </div>
  );
}

function LimitCellCard({
  account,
  name,
  window,
  reset,
  pooled,
  now,
  redeem,
  onRedeem,
}: CellPayload & {
  readonly now: number;
  readonly onRedeem: (choice: ResetCreditChoice) => void;
}) {
  const timestampFormat = usePrimarySettings((settings) => settings.timestampFormat);
  const locale = useLocale();
  const gt = useGT();
  const m = useMessages();
  const remaining = remainingPercent(window);
  const timeLeft = paceRemainingPercent(window, now);
  const resetsIn = formatResetsIn(window, now, m, "in");
  const tier = planTier(account);
  const where =
    account.environments.length > 0
      ? account.environments.map((environment) => environment.label).join(", ")
      : account.sourceLabel;
  const choices =
    redeem && account.redeem && account.limits.resetCredits?.availableCount
      ? resetCreditChoices(account.limits.resetCredits, account.redeem.input, now, true, m)
      : [];
  return (
    <div className="flex w-72 max-w-[calc(100vw-3rem)] flex-col gap-2.5 text-xs">
      <div className="flex min-w-0 flex-col gap-0.5">
        <span className="flex min-w-0 items-baseline gap-2 text-sm font-medium text-foreground">
          <span dir="auto" className="truncate">
            {name}
          </span>
          <span className="shrink-0 text-xs font-normal text-muted-foreground">{window.label}</span>
        </span>
        {account.email && account.email !== name ? (
          <RedactedSensitiveText
            value={account.email}
            ariaLabel={gt`Toggle account email visibility`}
            revealTooltip={gt`Click to reveal email`}
            hideTooltip={gt`Click to hide email`}
            className="w-fit"
          />
        ) : null}
      </div>
      <div className="flex flex-col gap-1 border-t border-border/60 pt-2.5">
        {tier ? (
          <DetailRow label={gt({ context: "subscription plan" })`Plan`}>{tier}</DetailRow>
        ) : null}
        {account.subscriptionEndsAt ? (
          <DetailRow label={gt`Plan ends`}>
            {formatUpcomingTimestamp(account.subscriptionEndsAt, timestampFormat, now)}
          </DetailRow>
        ) : null}
        {account.codexPrimedResets
          ?.filter((reset) => reset.claims_remaining > 0 && Date.parse(reset.expires_at) > now)
          .map((reset) => (
            <p key={reset.source} className="text-xs text-muted-foreground">
              {formatCodexPrimedReset(reset, locale, m)}
            </p>
          ))}
        {account.limits.usageCredits ? (
          <DetailRow label={gt`Credits`}>
            {formatUsageCredits(account.limits.usageCredits, m)}
          </DetailRow>
        ) : null}
        {where ? (
          <DetailRow
            label={
              account.environments.length > 0
                ? gt`Signed in`
                : gt({ context: "signed in through a source" })`Via`
            }
          >
            {where}
          </DetailRow>
        ) : null}
      </div>
      <div className="flex flex-col gap-1 border-t border-border/60 pt-2.5">
        <DetailRow label={gt({ context: "remaining usage" })`Left`}>{remaining}%</DetailRow>
        {window.resetsAt ? (
          <DetailRow label={gt({ context: "when the usage window resets" })`Resets`}>
            {formatUpcomingTimestamp(window.resetsAt, timestampFormat, now, undefined, m)}
            {resetsIn ? ` · ${resetsIn}` : ""}
          </DetailRow>
        ) : null}
        {timeLeft !== null ? (
          <DetailRow label={gt`Even pace`}>{gt`${{ timeLeft }}% left by now`}</DetailRow>
        ) : null}
        {reset && reset.restoresPercent > 0 ? (
          <DetailRow label={gt({ context: "a reset credit restores part of the pool" })`Restores`}>
            {gt`+${{ percent: reset.restoresPercent }}% of pool`}
          </DetailRow>
        ) : null}
        {pooled ? null : (
          <p className="text-muted-foreground">{gt`This cap applies to this account only.`}</p>
        )}
      </div>
      {choices.length > 0 && redeem ? (
        <div className="flex flex-col gap-1.5 border-t border-border/60 pt-2.5 text-muted-foreground">
          {choices.map((choice) => (
            <span key={choice.key} className="flex items-center gap-3">
              <span className="tabular-nums">{choice.summary}</span>
              {choice.availableCount > 0 ? (
                <Button
                  size="xs"
                  variant="outline"
                  disabled={redeem.busy || !redeem.canManageProviders}
                  className="ms-auto"
                  onClick={() => onRedeem(choice)}
                >
                  {redeem.busy ? gt`Using…` : choice.actionLabel}
                </Button>
              ) : null}
            </span>
          ))}
        </div>
      ) : null}
    </div>
  );
}

function ActiveCellPopover({
  handle,
  actions,
  payload,
  pools,
  now,
  onRedeem,
}: {
  readonly handle: ReturnType<typeof PopoverCreateHandle<CellPayload>>;
  readonly actions: RefObject<PopoverPrimitive.Root.Actions | null>;
  readonly payload: CellPayload;
  readonly pools: readonly LimitPool[];
  readonly now: number;
  readonly onRedeem: (choice: ResetCreditChoice) => void;
}) {
  const available = pools.some((pool) =>
    displayLimitWindows(pool).some((window) =>
      window.members.some(
        (member) =>
          member.account.key === payload.account.key &&
          member.window.id === payload.window.id &&
          member.window.kind === payload.window.kind &&
          // A cap that turns private (or pooled) moves to another trigger; the card must not
          // stay attached to the one that was replaced.
          Boolean(window.scopedAccount) === !payload.pooled &&
          Boolean(member.account.redeem) === Boolean(payload.redeem),
      ),
    ),
  );
  // The trigger is gone, so the popup has nothing to anchor to: an exit transition would
  // slide it to the viewport origin. Unmount it outright, which also clears Base UI's
  // active-trigger bookkeeping so the cell can open again when it comes back.
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- closes the popover handle and unmounts the Base UI popup before paint when its trigger is gone
  useLayoutEffect(() => {
    if (available) return;
    handle.close();
    actions.current?.unmount();
  }, [available, handle, actions]);
  return (
    <PopoverPopup side="top" sideOffset={6}>
      <LimitCellCard
        {...payload}
        now={now}
        onRedeem={(choice) => {
          handle.close();
          onRedeem(choice);
        }}
      />
    </PopoverPopup>
  );
}

/**
 * Below the container breakpoint the account name takes its own line above the cells, so three
 * windows still fit a phone. Rows are subgrids so every column lines up across rows.
 */
function LimitTable({
  label,
  columns,
  children,
}: {
  readonly label: string;
  readonly columns: ReadonlyArray<{ readonly key: string; readonly label: string }>;
  readonly children: ReactNode;
}) {
  const gt = useGT();
  return (
    <div className="@container/limits">
      <div
        role="table"
        aria-label={label}
        style={{ "--limit-columns": columns.length } as CSSProperties}
        className="grid grid-cols-[repeat(var(--limit-columns),minmax(0,1fr))] gap-x-4 @lg/limits:grid-cols-[fit-content(16rem)_repeat(var(--limit-columns),minmax(0,1fr))] @lg/limits:gap-x-6"
      >
        <div role="row" className="col-span-full grid grid-cols-subgrid pb-2">
          {/* Out of flow but still in the accessibility tree below the breakpoint, so the window
              headers keep their logical columns while the account name sits on its own line. */}
          <span role="columnheader" className="sr-only @lg/limits:not-sr-only">
            <span className="sr-only">{gt`Account`}</span>
          </span>
          {columns.map((column) => (
            <span
              key={column.key}
              role="columnheader"
              className="text-xs font-medium break-words text-muted-foreground"
            >
              {column.label}
            </span>
          ))}
        </div>
        {children}
      </div>
    </div>
  );
}

function LimitRow({
  header,
  children,
}: {
  readonly header: ReactNode;
  readonly children: ReactNode;
}) {
  return (
    <div
      role="row"
      className="col-span-full grid grid-cols-subgrid items-start gap-y-1.5 border-t border-border/60 py-2.5"
    >
      <div role="rowheader" className="col-span-full min-w-0 @lg/limits:col-span-1">
        {header}
      </div>
      {children}
    </div>
  );
}

/** A thin remaining-quota bar; the notch is where even spending would leave it. */
function LimitMeter({
  remaining,
  timeLeft,
  color,
}: {
  readonly remaining: number;
  readonly timeLeft: number | null;
  readonly color: string;
}) {
  const [meterRef, paceMark] = usePaceMark(timeLeft);
  return (
    <div ref={meterRef} aria-hidden className="relative h-2.5">
      <div className="absolute inset-0" style={paceMark?.gap}>
        <div className="absolute inset-x-0 inset-y-[3px] rounded-full bg-muted" />
        {remaining > 0 ? (
          <div
            className="absolute inset-y-[3px] left-0 rounded-full"
            style={{ width: `${remaining}%`, backgroundColor: color }}
          />
        ) : null}
      </div>
      {paceMark ? (
        <span
          className="absolute inset-y-0 w-0.5 -translate-x-1/2 rounded-full bg-foreground"
          style={paceMark.tick}
        />
      ) : null}
    </div>
  );
}

function CellFigures({
  remaining,
  aside,
  strong = false,
  pace,
}: {
  readonly remaining: number;
  readonly aside: ReactNode;
  readonly strong?: boolean;
  readonly pace?: ReactNode;
}) {
  const exhausted = remaining <= 0;
  return (
    <span className="flex min-w-0 flex-wrap items-baseline justify-between gap-x-2">
      <span className="inline-flex items-center gap-1.5">
        <span
          className={cn(
            "tabular-nums",
            strong ? "text-base font-semibold" : "text-sm font-medium",
            exhausted ? "text-muted-foreground" : "text-foreground",
          )}
        >
          {remaining}%
        </span>
        {strong ? (
          <span className="text-xs text-muted-foreground">
            <T context="remaining usage percentage">left</T>
          </span>
        ) : null}
        {pace}
      </span>
      {aside ? (
        <span
          className={cn(
            "min-w-0 text-xs tabular-nums",
            exhausted ? "font-medium text-foreground" : "text-muted-foreground",
          )}
        >
          {aside}
        </span>
      ) : null}
    </span>
  );
}

type PoolCell = { readonly member: LimitPoolMember; readonly pooled: boolean };

interface PoolColumn {
  readonly key: string;
  readonly window: LimitPoolWindow;
  readonly label: string;
  readonly cells: Map<string, PoolCell>;
  readonly zeroSpendCap: ReadonlySet<string>;
}

/**
 * A cap reported for one account only (a temporary Ultra session cap) joins the column of the
 * window it mirrors, keyed by that window's id, so the column stays put when a pooled reading
 * of the same window appears or goes away and several such caps share one column.
 */
function poolColumns(pool: LimitPool, label: (window: LimitPoolWindow) => string) {
  const columns = new Map<string, PoolColumn>();
  for (const window of displayLimitWindows(pool)) {
    const scoped = window.scopedAccount;
    const key = `${window.kind}:${scoped ? window.members[0]?.window.id : window.id}`;
    const cells = window.members.map(
      (member) => [member.account.key, { member, pooled: !scoped }] as const,
    );
    const host = columns.get(key);
    if (host) {
      for (const [account, cell] of cells)
        if (!host.cells.has(account)) host.cells.set(account, cell);
      continue;
    }
    columns.set(key, {
      key,
      window,
      label: label(window),
      cells: new Map(cells),
      zeroSpendCap: new Set(
        window.kind === "monthly"
          ? window.columns
              .filter((column) => !column.window && column.account.limits.zeroSpendCap)
              .map((column) => column.account.key)
          : [],
      ),
    });
  }
  return [...columns.values()];
}

function EmptyCell({ children }: { readonly children?: ReactNode }) {
  const gt = useGT();
  return (
    <div role="cell" className="text-sm text-muted-foreground/70">
      {children ?? (
        <>
          <span aria-hidden>–</span>
          <span className="sr-only">{gt`Not reported`}</span>
        </>
      )}
    </div>
  );
}

type ResetCredit = ReturnType<typeof useResetCredit> & {
  /** The account the last confirmed redemption ran for; its result shows on that account. */
  readonly owner: string | null;
  readonly confirmFor: (choice: ResetCreditChoice, accountKey: string) => void;
};
type Redeems = ReadonlyMap<EnvironmentId, ResetCredit>;

/**
 * One reset-credit flow per environment on the page, nested so each level's hook count is fixed.
 * Keyed by environment rather than account, so a refresh that reorders accounts or spends an
 * account's last credit never remounts an open confirmation or drops its result.
 */
function RedeemScope({
  environmentIds,
  redeems = new Map(),
  children,
}: {
  readonly environmentIds: readonly EnvironmentId[];
  readonly redeems?: Redeems;
  readonly children: (redeems: Redeems) => ReactNode;
}) {
  const [first, ...rest] = environmentIds;
  if (first === undefined) return children(redeems);
  return (
    <RedeemHost key={first} environmentId={first}>
      {(redeem) => (
        <RedeemScope environmentIds={rest} redeems={new Map(redeems).set(first, redeem)}>
          {children}
        </RedeemScope>
      )}
    </RedeemHost>
  );
}

function RedeemHost({
  environmentId,
  children,
}: {
  readonly environmentId: EnvironmentId;
  readonly children: (redeem: ResetCredit) => ReactNode;
}) {
  const redeem = useResetCredit(environmentId);
  // Attribution binds on confirm, not on open, so a canceled confirmation for another account
  // never moves an earlier result.
  const [pending, setPending] = useState<string | null>(null);
  const [owner, setOwner] = useState<string | null>(null);
  const flow: ResetCredit = {
    ...redeem,
    owner,
    confirmFor: (choice, accountKey) => {
      setPending(accountKey);
      redeem.confirm(choice);
    },
  };
  return (
    <>
      {children(flow)}
      <ResetCreditDialog
        open={redeem.confirming}
        onOpenChange={redeem.setConfirming}
        choice={redeem.choice}
        onConfirm={() => {
          setOwner(pending);
          void redeem.redeem();
        }}
        disabled={!redeem.canManageProviders}
      />
    </>
  );
}

function cellLabel(
  { name, window, account }: CellPayload,
  share: number | null,
  now: number,
  gt: ReturnType<typeof useGT>,
  m: ReturnType<typeof useMessages>,
) {
  const remaining = remainingPercent(window);
  const timeLeft = paceRemainingPercent(window, now);
  const credits = account.limits.resetCredits?.availableCount ?? 0;
  return [
    gt`${{ name: `${name} · ${window.label}` }}: ${{ remaining }}% left`,
    share === null ? null : gt`${{ share }}% of the pool`,
    formatResetsIn(window, now, m),
    timeLeft === null ? null : gt`${{ timeLeft }}% of the window left`,
    credits
      ? gt`${plural(
          { count: credits },
          {
            one: part`${{ count: credits }} reset credit banked`,
            other: part`${{ count: credits }} reset credits banked`,
          },
        )}`
      : null,
  ]
    .filter(Boolean)
    .join(", ");
}

/**
 * One account's share of the pool bar, drawn in exact proportion to its plan weight so the bar
 * agrees with the pooled figure; its fill is what the account has left. Pointer users can open
 * the card from it, and keyboard and screen-reader users reach the same card from the legend.
 */
function PoolSlice({
  payload,
  weight,
  refillPercent,
  color,
  now,
}: {
  readonly payload: CellPayload;
  readonly weight: number;
  readonly refillPercent: number;
  readonly color: string;
  readonly now: number;
}) {
  const popover = use(CellPopoverContext) ?? undefined;
  const remaining = remainingPercent(payload.window);
  const [barRef, paceMark] = usePaceMark(paceRemainingPercent(payload.window, now));
  // Upstream's pool segment (SegmentTriggers in UsageLimitsPooled.tsx) drawn as a weighted slice.
  return (
    <PopoverTrigger
      handle={popover}
      payload={payload}
      openOnHover
      nativeButton={false}
      render={
        <span
          ref={barRef}
          aria-hidden
          tabIndex={-1}
          data-pool-slice=""
          style={{ flex: `${weight} 1 0%`, ...paceMark?.gappedTrack }}
          className="relative block h-5 min-w-0 cursor-pointer rounded-md bg-muted outline-none"
        />
      }
    >
      <span className="absolute inset-0 overflow-hidden rounded-md">
        <span className="absolute inset-0" style={paceMark?.gap}>
          <span
            className="absolute inset-y-0 left-0 rounded-md opacity-35"
            style={{ width: `${remaining}%`, backgroundColor: color }}
          />
          {remaining < 100 && payload.reset && refillPercent > 0 ? (
            <span
              className="absolute inset-y-0 right-0 opacity-20"
              style={{
                width: `${Math.min(100 - remaining, refillPercent)}%`,
                // A bare 45° gradient repeats every 5√2px, so some stripes rasterize thinner; a whole-pixel tile doesn't.
                backgroundImage: `repeating-linear-gradient(135deg, transparent 0 1px, ${color} 1px 2px, transparent 2px 50%)`,
                backgroundSize: "7px 7px",
              }}
            />
          ) : null}
        </span>
      </span>
      {paceMark ? (
        <span
          className="absolute inset-y-0.5 w-0.5 -translate-x-1/2 rounded-full bg-foreground"
          style={paceMark.tick}
        />
      ) : null}
    </PopoverTrigger>
  );
}

/**
 * The slice's label. Entries grow by plan weight so they sit under their slices when there is
 * room, and wrap instead of squeezing the bar when there is not.
 */
function PoolLegendItem({
  payload,
  weight,
  share,
  now,
}: {
  readonly payload: CellPayload;
  readonly weight: number;
  readonly share: number | null;
  readonly now: number;
}) {
  const popover = use(CellPopoverContext) ?? undefined;
  const gt = useGT();
  const m = useMessages();
  const { account, name, window } = payload;
  const remaining = remainingPercent(window);
  const exhausted = remaining <= 0;
  const tier = planTier(account);
  const resetsIn = formatResetsIn(window, now, m, "in");
  const credits = account.limits.resetCredits?.availableCount ?? 0;
  return (
    <PopoverTrigger
      handle={popover}
      payload={payload}
      openOnHover
      render={
        <button
          type="button"
          aria-label={cellLabel(payload, share, now, gt, m)}
          style={{ flex: `${weight} 1 0%` }}
          className="flex min-w-11 cursor-pointer flex-col rounded-md px-0.5 py-0.5 text-start outline-none hover:bg-accent/60 focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset data-[popup-open]:bg-accent/60"
        />
      }
    >
      <span aria-hidden className="flex min-w-0 items-center gap-1.5">
        <span
          className={cn(
            "text-sm font-medium tabular-nums",
            exhausted ? "text-muted-foreground" : "text-foreground",
          )}
        >
          {remaining}%
        </span>
        {credits ? (
          <span className="inline-flex shrink-0 items-center gap-0.5 text-xs font-medium text-foreground tabular-nums">
            <TicketIcon className="size-3" />
            {credits}
          </span>
        ) : null}
      </span>
      <span aria-hidden className="w-full truncate text-xs text-muted-foreground">
        <span className={exhausted ? undefined : "text-foreground/80"}>{name}</span>
        {[tier, resetsIn].filter(Boolean).map((detail) => ` · ${detail}`)}
      </span>
    </PopoverTrigger>
  );
}

/** A cap that binds one account only (a temporary Ultra session cap) sits apart from the pool. */
function ScopedCapRow({
  payload,
  color,
  now,
}: {
  readonly payload: CellPayload;
  readonly color: string;
  readonly now: number;
}) {
  const popover = use(CellPopoverContext) ?? undefined;
  const gt = useGT();
  const m = useMessages();
  const remaining = remainingPercent(payload.window);
  const resetsIn = formatResetsIn(payload.window, now, m, "in");
  return (
    <PopoverTrigger
      handle={popover}
      payload={payload}
      openOnHover
      render={
        <button
          type="button"
          aria-label={cellLabel(payload, null, now, gt, m)}
          className="-mx-1 grid cursor-pointer grid-cols-[minmax(0,9rem)_minmax(2rem,1fr)_auto] items-center gap-x-3 rounded-md px-1 py-0.5 text-start text-xs outline-none hover:bg-accent/60 focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset data-[popup-open]:bg-accent/60"
        />
      }
    >
      <span aria-hidden className="truncate text-foreground/80">
        {payload.name}
      </span>
      <LimitMeter
        remaining={remaining}
        timeLeft={paceRemainingPercent(payload.window, now)}
        color={color}
      />
      <span aria-hidden className="text-muted-foreground tabular-nums">
        <span
          className={cn("font-medium", remaining > 0 ? "text-foreground" : "text-muted-foreground")}
        >
          {remaining}%
        </span>
        {resetsIn ? ` · ${resetsIn}` : null}
      </span>
    </PopoverTrigger>
  );
}

function PoolWindowBlock({
  column,
  accounts,
  names,
  redeems,
  color,
  now,
}: {
  readonly column: PoolColumn;
  readonly accounts: readonly LimitAccount[];
  readonly names: ReadonlyMap<string, string>;
  readonly redeems: Redeems;
  readonly color: string;
  readonly now: number;
}) {
  const gt = useGT();
  const m = useMessages();
  const { window } = column;
  const pooledWindow = window.scopedAccount ? null : window;
  const nextRefill = pooledWindow?.resets.find(
    (reset) => reset.at > now && reset.restoresPercent > 0,
  );
  const payload = (account: LimitAccount, cell: PoolCell): CellPayload => ({
    account,
    name: names.get(account.key) ?? providerLabel(account.driver),
    window: cell.member.window,
    // A private cap's refill is its own; only pooled cells restore part of the pool.
    reset: cell.pooled
      ? window.resets.find((reset) => reset.member.account.key === account.key)
      : undefined,
    pooled: cell.pooled,
    redeem: account.redeem ? (redeems.get(account.redeem.environmentId) ?? null) : null,
  });
  const cells = accounts.flatMap((account) => {
    const cell = column.cells.get(account.key);
    return cell ? [{ account, cell, payload: payload(account, cell) }] : [];
  });
  const pooled = cells.filter(({ cell }) => cell.pooled);
  const scoped = cells.filter(({ cell }) => !cell.pooled);
  const totalWeight = pooled.reduce((sum, { cell }) => sum + cell.member.weight, 0);
  const shareOf = (weight: number) =>
    pooled.length > 1 ? Math.round((weight / totalWeight) * 100) : null;
  const zeroSpendCap = accounts.filter((account) => column.zeroSpendCap.has(account.key));
  const accentOf = (account: LimitAccount) =>
    normalizeProviderAccentColor(account.accentColor) ?? color;
  return (
    <div role="group" aria-label={column.label} className="flex flex-col gap-2">
      <div className="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
        <span className="text-xs font-medium text-muted-foreground">{column.label}</span>
        {pooledWindow ? (
          <>
            <span className="text-lg leading-6 font-semibold text-foreground tabular-nums">
              {pooledWindow.remainingPercent}%
            </span>
            <span className="text-xs text-muted-foreground">
              {pooled.length === 1 ? (
                <T context="remaining usage percentage">left</T>
              ) : pooled.length < accounts.length ? (
                <T context="remaining usage percentage of the accounts that share this limit">
                  left in pool
                </T>
              ) : (
                <T context="remaining usage percentage, summed over every account">
                  left across all accounts
                </T>
              )}
            </span>
            {pooledWindow.pace ? (
              <span className="self-center">
                <PaceIcon pace={pooledWindow.pace} />
              </span>
            ) : null}
          </>
        ) : (
          <span className="text-xs text-muted-foreground">{gt`Each account has its own cap`}</span>
        )}
        {nextRefill ? (
          <span className="ms-auto inline-flex items-baseline gap-1 text-xs text-muted-foreground tabular-nums">
            <RotateCwIcon aria-hidden className="size-3 shrink-0 self-center" />
            <span>
              <T context="usage limit refill">
                <span className="font-medium text-foreground">
                  +<Var>{nextRefill.restoresPercent}</Var>%
                </span>{" "}
                in <Var>{formatDuration(nextRefill.at - now, m)}</Var>
              </T>
            </span>
          </span>
        ) : null}
      </div>
      {pooled.length > 0 ? (
        <div className="flex flex-col gap-1">
          <div className="flex gap-1">
            {pooled.map(({ account, cell, payload }) => (
              <PoolSlice
                key={account.key}
                payload={payload}
                weight={cell.member.weight}
                refillPercent={cell.member.refillPercent}
                color={accentOf(account)}
                now={now}
              />
            ))}
          </div>
          <div className="-mx-0.5 flex flex-wrap gap-x-1 gap-y-1">
            {pooled.map(({ account, cell, payload }) => (
              <PoolLegendItem
                key={account.key}
                payload={payload}
                weight={cell.member.weight}
                share={shareOf(cell.member.weight)}
                now={now}
              />
            ))}
          </div>
        </div>
      ) : null}
      {zeroSpendCap.map((account) => (
        <span key={account.key} className="text-xs text-muted-foreground">
          {gt`${{ name: names.get(account.key) ?? providerLabel(account.driver) }}: $0 cap`}
        </span>
      ))}
      {scoped.length > 0 ? (
        <div className="flex flex-col gap-0.5">
          {pooled.length > 0 ? (
            <span className="text-xs text-muted-foreground">{gt`Per-account caps`}</span>
          ) : null}
          {scoped.map(({ account, payload }) => (
            <ScopedCapRow key={account.key} payload={payload} color={accentOf(account)} now={now} />
          ))}
        </div>
      ) : null}
    </div>
  );
}

function PoolCard({
  pool,
  redeems,
  now,
}: {
  readonly pool: LimitPool;
  readonly redeems: Redeems;
  readonly now: number;
}) {
  const m = useMessages();
  const gt = useGT();
  const headingId = useId();
  const color = barColor(pool.driver);
  const provider = providerLabel(pool.driver);
  const details = (window: LimitPoolWindow) =>
    pool.driver === "cursor" ? cursorUsageWindowDetails(window.id, pool, m) : undefined;
  const columns = poolColumns(pool, (window) => details(window)?.label ?? window.label);
  const accounts = pool.accounts.filter((account) =>
    columns.some((column) => column.cells.has(account.key)),
  );
  const names = limitAccountNames(accounts);
  const notes = [
    ...new Set(
      columns.flatMap((column) => {
        const description = details(column.window)?.description;
        return [
          description ? `${column.label}: ${description}` : null,
          poolCapacityNote(column.window, m) || null,
        ].filter((note): note is string => note !== null);
      }),
    ),
  ];
  // Read from the flow, not the account's redeem route, which a hub account loses with its last credit.
  const statuses = [...redeems].flatMap(([environmentId, redeem]) => {
    const { owner } = redeem;
    if (!owner || !accounts.some((account) => account.key === owner)) return [];
    const text = redeem.busy ? gt`Using reset credit…` : redeem.status;
    return text ? [{ key: environmentId, owner, text }] : [];
  });
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-3">
      <h2 id={headingId} className="flex items-center gap-2 text-sm font-medium text-foreground">
        <ProviderInstanceIcon
          driverKind={pool.driver}
          displayName={provider}
          indicatorBackground="var(--background)"
          className="size-5"
          iconClassName="size-4 text-foreground/80"
        />
        {provider}
      </h2>
      <div className="flex flex-col gap-4 rounded-lg border border-border/60 px-4 py-3">
        {columns.map((column) => (
          <PoolWindowBlock
            key={column.key}
            column={column}
            accounts={accounts}
            names={names}
            redeems={redeems}
            color={color}
            now={now}
          />
        ))}
        {statuses.map((status) => (
          <p key={status.key} role="status" className="text-xs text-muted-foreground">
            {names.get(status.owner)}
            {" · "}
            {status.text}
          </p>
        ))}
        {notes.length > 0 ? (
          <div className="flex flex-col gap-0.5 border-t border-border/60 pt-2.5 text-xs text-muted-foreground">
            {notes.map((note) => (
              <p key={note}>{note}</p>
            ))}
          </div>
        ) : null}
      </div>
    </section>
  );
}

/** `inserts` are other provider cards placed among the pools by the shared usage provider order. */
export function UsageLimitPools({
  pools,
  inserts = [],
  environmentIds,
  now,
}: {
  readonly pools: readonly LimitPool[];
  readonly inserts?: readonly {
    readonly key: string;
    readonly driver: string;
    readonly node: ReactNode;
  }[];
  readonly environmentIds: readonly EnvironmentId[];
  readonly now: number;
}) {
  const cards = orderByUsageDriver(
    [
      ...pools.map((pool) => ({
        key: `pool:${pool.driver}`,
        driver: pool.driver,
        pool,
        node: null,
      })),
      ...inserts.map(({ key, driver, node }) => ({ key, driver, pool: null, node })),
    ],
    ({ driver }) => driver,
  );
  const [popover] = useState(() => PopoverCreateHandle<CellPayload>());
  const actions = useRef<PopoverPrimitive.Root.Actions | null>(null);
  return (
    <RedeemScope environmentIds={environmentIds.toSorted()}>
      {(redeems) => (
        <>
          <CellPopoverContext value={popover}>
            {cards.map((card) =>
              card.pool ? (
                <PoolCard key={card.key} pool={card.pool} redeems={redeems} now={now} />
              ) : (
                <Fragment key={card.key}>{card.node}</Fragment>
              ),
            )}
          </CellPopoverContext>
          <Popover handle={popover} actionsRef={actions}>
            {({ payload }) =>
              payload ? (
                <ActiveCellPopover
                  handle={popover}
                  actions={actions}
                  payload={payload}
                  pools={pools}
                  now={now}
                  onRedeem={(choice) => payload.redeem?.confirmFor(choice, payload.account.key)}
                />
              ) : null
            }
          </Popover>
        </>
      )}
    </RedeemScope>
  );
}

/** One account's quota windows: rows are model groups, columns the window lengths. */
export function HttpQuotaMatrix({
  label,
  windows,
  providerInstanceId,
  now,
}: {
  readonly label: string;
  readonly windows: readonly ServerProviderUsageWindow[];
  readonly providerInstanceId: string | undefined;
  readonly now: number;
}) {
  // Columns are a window kind and label; a group reporting that pair twice gets a second column.
  const groups = groupHttpQuotaWindows(windows).map(([group, rows]) => {
    const seen = new Map<string, number>();
    return {
      group,
      cells: new Map(
        rows.map((window) => {
          const id = JSON.stringify([window.kind, window.label]);
          const nth = seen.get(id) ?? 0;
          seen.set(id, nth + 1);
          return [`${id}#${nth}`, window] as const;
        }),
      ),
    };
  });
  const columns = [
    ...new Map(
      groups
        .flatMap(({ cells }) => [...cells].map(([key, window]) => ({ key, window })))
        .sort((left, right) => compareUsageWindowKinds(left.window, right.window))
        .map(({ key, window }) => [key, { key, label: window.label }] as const),
    ).values(),
  ];
  const color =
    providerInstanceId === "antigravity"
      ? barColor(ProviderDriverKind.make("antigravity"))
      : "var(--foreground)";
  return (
    <LimitTable label={label} columns={columns}>
      {groups.map(({ group, cells }) => (
        <LimitRow
          key={group}
          header={<span className="text-sm font-medium text-foreground">{group || label}</span>}
        >
          {columns.map((column) => {
            const window = cells.get(column.key);
            return window ? (
              <HttpQuotaCell key={column.key} window={window} color={color} now={now} />
            ) : (
              <EmptyCell key={column.key} />
            );
          })}
        </LimitRow>
      ))}
    </LimitTable>
  );
}

function HttpQuotaCell({
  window,
  color,
  now,
}: {
  readonly window: ServerProviderUsageWindow;
  readonly color: string;
  readonly now: number;
}) {
  const timestampFormat = usePrimarySettings((settings) => settings.timestampFormat);
  const gt = useGT();
  const m = useMessages();
  const { label } = window;
  const remaining = remainingPercent(window);
  const timeLeft = paceRemainingPercent(window, now);
  const resetsIn = formatResetsIn(window, now, m);
  const resetsAt = window.resetsAt
    ? formatUpcomingTimestamp(window.resetsAt, timestampFormat, now, undefined, m)
    : null;
  const summary =
    timeLeft === null
      ? resetsIn
        ? gt`${{ label }}: ${{ remaining }}% left, ${{ resetsIn }}`
        : gt`${{ label }}: ${{ remaining }}% left`
      : resetsIn
        ? gt`${{ label }}: ${{ remaining }}% left, ${{ timeLeft }}% of the window left, ${{ resetsIn }}`
        : gt`${{ label }}: ${{ remaining }}% left, ${{ timeLeft }}% of the window left`;
  const figures = (
    <>
      <CellFigures remaining={remaining} aside={formatResetsIn(window, now, m, "in")} />
      <LimitMeter remaining={remaining} timeLeft={timeLeft} color={color} />
    </>
  );
  return (
    <div role="cell" className="min-w-0">
      {resetsAt ? (
        <SharedTooltipTrigger
          render={
            <div
              role="img"
              aria-label={summary}
              tabIndex={0}
              className="flex flex-col gap-1 rounded-sm outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset"
            />
          }
          label={
            resetsIn ? gt`Resets ${{ resetsAt }} · ${{ resetsIn }}` : gt`Resets ${{ resetsAt }}`
          }
        >
          {figures}
        </SharedTooltipTrigger>
      ) : (
        <div role="img" aria-label={summary} className="flex flex-col gap-1">
          {figures}
        </div>
      )}
    </div>
  );
}
