import { formatCompactRelativeTime } from "@t3tools/client-runtime/relative-time";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { usageLimitsShowUsedAtom } from "../../state/preferences";
import { useAtomValue } from "@effect/atom-react";
import { useNavigation, type StaticScreenProps } from "@react-navigation/native";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { providerClients } from "@t3tools/client-runtime/provider-clients";
import { normalizeProviderAccentColor } from "@t3tools/client-runtime/state/provider-instance-display";
import {
  collectCodexCreditPolicies,
  collectHttpQuotaSources,
  collectLimitAccounts,
  collectLimitPools,
  displayLimitWindows,
  groupHttpQuotaWindows,
  paceRemainingPercent,
  remainingPercent,
  usageLimitDisplayPercent,
  type LimitAccount,
  type LimitPoolWindow,
} from "@t3tools/shared/usageLimits";
import {
  collectExternalUsageLinks,
  collectLimitNotices,
  cursorUsageWindowDetails,
  formatCodexExpectedReset,
  formatCodexPrimedReset,
  formatDuration,
  formatUsageCredits,
  poolCapacityNote,
} from "@t3tools/shared/usageLimitsCopy";
import { arrangeUsageLimits, orderByUsageDriver } from "@t3tools/shared/usageProviderOrder";
import { msg, T, useGT, useLocale, useMessages, Var, plural, part } from "gt-react-native";
import { type ReactNode, use, useId, useState } from "react";
import { Pressable, View } from "react-native";
import { useNowAfter, useNowMinuteMs } from "../../lib/clock";
import { tryOpenExternalUrl } from "../../lib/openExternalUrl";
import { ScreenScrollView as ScrollView } from "../../components/ui/ScreenScrollView";
import { Defs, Path, Pattern, Rect, Svg } from "react-native-svg";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { ThemedSwitch } from "../../components/ui/ThemedSwitch";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { ProviderIcon } from "../../components/ProviderIcon";
import type { MessageResolver } from "../../i18n/messages";
import { SettingsScreen } from "../settings/components/SettingsScreen";
import { environmentPresentations } from "../../state/presentation";
import { NativeWorkspaceTabActivityContext } from "../../native/v5-workspace-context";
import { useAtomValueWhileVisible } from "../home/home-route-visibility";
import { refillLabel, ResetCredits, resetLabels, WindowRow } from "./UsageLimitsSection";
import { usageProviderKind, useProviderColors } from "./usageProviders";
import { routesThreads, UsageRouting } from "./UsageRouting.fork";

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
    <View className="gap-3 rounded-[24px] bg-grouped-card p-4">
      <Text className="text-base font-t3-medium text-foreground">{source.label}</Text>
      <View className="flex-row items-center justify-between gap-3">
        <View className="shrink">
          <Text className="text-sm text-foreground">{label}</Text>
          <Text className="text-xs text-foreground-muted">
            {gt`Applies to every client that routes through this hub.`}
          </Text>
        </View>
        <ThemedSwitch
          accessibilityLabel={label}
          disabled={!allowed || busy}
          value={source.policy.enabled}
          onValueChange={(enabled) => void change(enabled)}
        />
      </View>
      {source.policy.expected_resets.map((reset) => (
        <View key={`${reset.account ?? ""}:${reset.window}`}>
          <Text className="text-sm text-foreground-muted">
            {formatCodexExpectedReset(reset, locale, m)}
          </Text>
          {reset.account === undefined ? (
            <Text className="text-sm text-foreground-muted">{gt`All Codex accounts`}</Text>
          ) : (
            <RedactedAccountLabel value={reset.account} />
          )}
        </View>
      ))}
    </View>
  );
}

function RedactedAccountLabel({
  value,
  email = false,
}: {
  readonly value: string;
  readonly email?: boolean;
}) {
  const [revealed, setRevealed] = useState(false);
  const gt = useGT();
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={
        email
          ? revealed
            ? gt`Hide account email`
            : gt`Reveal account email`
          : revealed
            ? gt`Hide account label`
            : gt`Reveal account label`
      }
      onPress={() => setRevealed((value) => !value)}
      className="min-h-[44px] justify-center"
    >
      <Text className="text-sm text-foreground-muted">
        {revealed ? value : email || value.includes("@") ? "••••••@••••••" : "••••••"}
      </Text>
    </Pressable>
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
    <View className="shrink items-end gap-1">
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ disabled: busy || until > clock, busy }}
        className="min-h-11 justify-center rounded-lg border border-border px-3 disabled:opacity-50"
        disabled={busy || until > clock}
        onPress={() => void run()}
      >
        <Text className="text-sm font-t3-medium text-foreground">
          {busy ? gt`Refreshing…` : gt`Refresh`}
        </Text>
      </Pressable>
      {message ? (
        <Text accessibilityLiveRegion="polite" className="text-right text-xs text-foreground-muted">
          {message}
        </Text>
      ) : null}
    </View>
  );
}

const PACE_LABEL = {
  ahead: msg("Ahead of pace"),
  on: msg("On pace"),
  under: msg("Under pace"),
} as const;

function accountName(account: LimitAccount, resolve: MessageResolver) {
  if (account.displayName) return account.displayName;
  if (!account.email) return providerClients.get(account.driver)?.label ?? account.driver;
  return (
    emailInitials(account.email) || resolve(msg({ context: "fallback account name" })`Account`)
  );
}

function emailInitials(email: string) {
  const [local = "", domain = ""] = email.split("@");
  return `${local[0] ?? ""}${domain[0] ?? ""}`.toUpperCase();
}

function accountHue(email: string) {
  let hash = 0;
  for (let index = 0; index < email.length; index += 1) {
    hash = (hash * 31 + email.charCodeAt(index)) | 0;
  }
  return Math.abs(hash) % 360;
}

// Same hashed hue as the web account chip, so an account keeps its color across clients.
function AccountChip({ email }: { readonly email: string }) {
  const hue = accountHue(email);
  return (
    <View
      className="size-5 items-center justify-center rounded-full"
      style={{ backgroundColor: `hsl(${hue}, 45%, 82%)` }}
    >
      <Text className="text-[9px] font-t3-bold" style={{ color: `hsl(${hue}, 45%, 28%)` }}>
        {emailInitials(email)}
      </Text>
    </View>
  );
}

// Same gap-and-tick as the Limits rows; labeled pooled bars use edge notches to stay off text.
function PaceGap({
  timeLeft,
  children,
  notched = false,
}: {
  readonly timeLeft: number | null;
  readonly children: ReactNode;
  readonly notched?: boolean;
}) {
  const [width, setWidth] = useState(0);
  const tickX =
    timeLeft === null || width < 6
      ? null
      : Math.min(Math.max((width * timeLeft) / 100, 3), width - 3);
  return (
    <View
      pointerEvents="none"
      className="absolute inset-0"
      onLayout={(event) => setWidth(event.nativeEvent.layout.width)}
    >
      {tickX === null || notched
        ? children
        : (
            [
              [0, tickX - 3],
              [tickX + 3, width],
            ] as const
          ).map(([start, end]) => (
            <View
              key={start}
              className="absolute top-0 bottom-0 overflow-hidden"
              style={{ left: start, width: end - start }}
            >
              <View className="absolute top-0 bottom-0" style={{ left: -start, width }}>
                {children}
              </View>
            </View>
          ))}
      {tickX !== null && notched ? (
        (["top", "bottom"] as const).map((edge) => (
          <View
            key={edge}
            className={
              edge === "top"
                ? "absolute top-0 h-1.5 w-1.5 items-center rounded-b-[2px] bg-grouped-card py-px"
                : "absolute bottom-0 h-1.5 w-1.5 items-center rounded-t-[2px] bg-grouped-card py-px"
            }
            style={{ left: tickX - 3 }}
          >
            <View className="w-0.5 flex-1 rounded-full bg-foreground" />
          </View>
        ))
      ) : tickX !== null ? (
        <View
          className="absolute top-0.5 bottom-0.5 w-0.5 rounded-full bg-foreground"
          style={{ left: tickX - 1 }}
        />
      ) : null}
    </View>
  );
}

function AccountSegment({
  remaining,
  color,
  refillPercent,
  solid = false,
}: {
  readonly remaining: number;
  readonly color: string;
  readonly refillPercent: number;
  readonly solid?: boolean;
}) {
  const showUsed = useAtomValue(usageLimitsShowUsedAtom) === true;
  const patternId = useId().replace(/:/g, "");
  const [size, setSize] = useState({ width: 0, height: 0 });
  return (
    <View
      pointerEvents="none"
      className="absolute inset-0"
      onLayout={(event) => {
        const { width, height } = event.nativeEvent.layout;
        setSize((previous) =>
          previous.width === width && previous.height === height ? previous : { width, height },
        );
      }}
    >
      {size.width > 0 && size.height > 0 ? (
        // Numeric canvas dimensions clear Android SVG geometry cached before a segment resized.
        // The shapes are numeric too: iOS resolves percentages against the canvas size it first drew.
        <Svg width={size.width} height={size.height} accessible={false}>
          <Defs>
            <Pattern id={patternId} width={6} height={6} patternUnits="userSpaceOnUse">
              <Path d="M-1 1L1 -1M0 6L6 0M5 7L7 5" stroke={color} strokeWidth={1} opacity={0.22} />
            </Pattern>
          </Defs>
          <Rect
            width={(size.width * usageLimitDisplayPercent(remaining, showUsed)) / 100}
            height={size.height}
            fill={color}
            opacity={solid ? 0.85 : 0.35}
          />
          {refillPercent > 0 ? (
            <Rect
              x={
                (size.width *
                  (showUsed
                    ? Math.max(0, 100 - remaining - refillPercent)
                    : 100 - Math.min(100 - remaining, refillPercent))) /
                100
              }
              width={(size.width * Math.min(100 - remaining, refillPercent)) / 100}
              height={size.height}
              fill={`url(#${patternId})`}
            />
          ) : null}
        </Svg>
      ) : null}
    </View>
  );
}

function PoolWindowRow({
  pool,
  color,
  now,
  environmentIds,
  label,
  heading,
  accountLabel,
  description,
  wide,
}: {
  readonly pool: LimitPoolWindow;
  readonly color: string;
  readonly now: number;
  readonly environmentIds: readonly string[] | null;
  readonly label?: string | null;
  readonly heading?: ReactNode;
  readonly accountLabel: string;
  readonly description?: string;
  readonly wide: boolean;
}) {
  const showUsed = useAtomValue(usageLimitsShowUsedAtom) === true;
  const navigation = useNavigation();
  const gt = useGT();
  const m = useMessages();
  const [barWidth, setBarWidth] = useState(0);
  // Each segment needs room for its account, percent and reset to label itself.
  const weights = pool.columns.map((member) => (member.window ? member.weight : 1));
  const totalWeight = weights.reduce((sum, weight) => sum + weight, 0);
  const segmentWidth = (barWidth * Math.min(...weights)) / totalWeight;
  const inlineLabels = wide && segmentWidth >= 96;
  const inlineReset = wide && segmentWidth >= 150;
  const inlineName = wide && segmentWidth >= 220;
  const nextRefill = pool.resets.find((reset) => reset.at > now && reset.restoresPercent > 0);
  const capacityNote = poolCapacityNote(pool, m);
  const openAccount = (account: LimitAccount) =>
    navigation.navigate("SettingsUsageAccount", {
      accountKey: account.key,
      windowId: pool.id,
      windowKind: pool.kind,
      environmentIds,
    });
  const single = pool.columns.length === 1 ? pool.members[0] : undefined;
  const refill = nextRefill
    ? refillLabel(nextRefill.member.window, now, nextRefill.restoresPercent, m)
    : null;
  const reset = refill ?? (single && resetLabels(single.window, now, m)?.full);
  const timeLeft = single ? paceRemainingPercent(single.window, now) : null;
  const quotaLabel = showUsed
    ? gt`${{ used: usageLimitDisplayPercent(pool.remainingPercent, true) }}% used`
    : gt`${{ remaining: pool.remainingPercent }}% left`;
  const summary = (
    <View className="gap-1.5">
      <View className="flex-row items-center gap-2">
        {heading ??
          (label !== null ? (
            <Text className="min-w-0 flex-1 text-base font-t3-medium text-foreground">
              {label ?? pool.label}
              {pool.scopedAccount ? ` · ${accountName(pool.scopedAccount, m)}` : null}
            </Text>
          ) : null)}
        <Text className="text-base font-t3-medium tabular-nums text-foreground">{quotaLabel}</Text>
        {single ? (
          <SymbolView
            name="chevron.right"
            size={12}
            tintColorClassName="accent-foreground-tertiary"
          />
        ) : null}
      </View>
      {description ? <Text className="text-sm text-foreground-muted">{description}</Text> : null}
      {capacityNote ? <Text className="text-sm text-foreground-muted">{capacityNote}</Text> : null}
      {single ? (
        <View className="h-2.5">
          <PaceGap
            timeLeft={timeLeft === null ? null : usageLimitDisplayPercent(timeLeft, showUsed)}
          >
            <View className="absolute inset-0 overflow-hidden rounded-full bg-subtle">
              <AccountSegment
                remaining={pool.remainingPercent}
                color={normalizeProviderAccentColor(single.account.accentColor) ?? color}
                refillPercent={single.window.resetsAt ? single.refillPercent : 0}
                solid
              />
            </View>
          </PaceGap>
        </View>
      ) : null}
      {reset || pool.pace ? (
        <View className="flex-row flex-wrap items-center justify-between gap-x-2 gap-y-1">
          {reset ? (
            <Text className="text-sm tabular-nums text-foreground-muted">{reset}</Text>
          ) : null}
          {pool.pace ? (
            <Text className="text-sm text-foreground-muted">{m(PACE_LABEL[pool.pace])}</Text>
          ) : null}
        </View>
      ) : null}
    </View>
  );
  if (single) {
    return (
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={[
          accountLabel,
          label === null ? null : (label ?? pool.label),
          description,
          quotaLabel,
          timeLeft === null ? null : gt`${{ timeLeft }}% of the window left`,
          reset,
          pool.pace && m(PACE_LABEL[pool.pace]),
        ]
          .filter(Boolean)
          .join(", ")}
        accessibilityHint={gt`Show account details`}
        onPress={() => openAccount(single.account)}
        className="min-h-[44px] justify-center active:opacity-60"
      >
        {summary}
      </Pressable>
    );
  }
  const bar = (
    <View
      className="flex-row gap-1"
      onLayout={(event) => setBarWidth(event.nativeEvent.layout.width)}
    >
      {pool.columns.map((member, index) => {
        if (!member.window)
          return (
            <View
              key={member.account.key}
              className={wide ? "h-9 min-w-0 flex-1" : "h-7 min-w-0 flex-1"}
            />
          );
        const { account, window } = member;
        const remaining = remainingPercent(window);
        const used = usageLimitDisplayPercent(remaining, true);
        const timeLeft = paceRemainingPercent(window, now);
        const credits = account.limits.resetCredits?.availableCount ?? 0;
        const resetsIn = resetLabels(window, now, m)?.compact;
        return (
          <Pressable
            key={account.key}
            accessibilityRole="button"
            accessibilityLabel={
              showUsed
                ? timeLeft === null
                  ? gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ used }}% used`
                  : gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ used }}% used, ${{ timeLeft }}% of the window left`
                : timeLeft === null
                  ? gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ remaining }}% left`
                  : gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ remaining }}% left, ${{ timeLeft }}% of the window left`
            }
            accessibilityHint={gt`Show account details`}
            onPress={() => openAccount(account)}
            className={wide ? "h-9 min-w-0 rounded-md" : "h-7 min-w-0 rounded-md"}
            style={{ flexBasis: 0, flexGrow: member.weight }}
          >
            <PaceGap
              timeLeft={timeLeft === null ? null : usageLimitDisplayPercent(timeLeft, showUsed)}
              notched
            >
              <View className="absolute inset-0 rounded-md bg-subtle" />
              <View className="absolute inset-0 overflow-hidden rounded-md">
                <AccountSegment
                  remaining={remainingPercent(window)}
                  color={normalizeProviderAccentColor(account.accentColor) ?? color}
                  refillPercent={window.resetsAt ? member.refillPercent : 0}
                />
              </View>
            </PaceGap>
            {inlineLabels ? (
              <View
                pointerEvents="none"
                className="absolute inset-0 flex-row items-center justify-between gap-2 overflow-hidden rounded-md px-2"
              >
                <View className="min-w-0 shrink flex-row items-center gap-1.5">
                  {account.email ? <AccountChip email={account.email} /> : null}
                  {account.email && !(account.displayName && inlineName) ? null : (
                    <Text
                      numberOfLines={1}
                      className="min-w-0 shrink text-xs font-t3-medium text-foreground"
                    >
                      {accountName(account, m)}
                    </Text>
                  )}
                  <Text className="text-sm font-t3-bold tabular-nums text-foreground">
                    {usageLimitDisplayPercent(remainingPercent(window), showUsed)}%
                  </Text>
                </View>
                {inlineReset && (resetsIn || credits) ? (
                  <View className="shrink-0 flex-row items-center gap-1 rounded bg-grouped-card/85 px-1.5 py-0.5">
                    {resetsIn ? (
                      <>
                        <SymbolView
                          name="arrow.clockwise"
                          size={11}
                          tintColorClassName="accent-foreground-muted"
                        />
                        <Text className="text-xs tabular-nums text-foreground-muted">
                          {resetsIn}
                        </Text>
                      </>
                    ) : null}
                    {credits ? (
                      <>
                        <SymbolView name="ticket" size={12} tintColorClassName="accent-icon" />
                        <Text className="text-xs font-t3-medium tabular-nums text-foreground">
                          {credits}
                        </Text>
                      </>
                    ) : null}
                  </View>
                ) : null}
              </View>
            ) : (
              <View
                pointerEvents="none"
                className="absolute inset-0 items-center justify-center overflow-hidden rounded-md"
              >
                <Text
                  numberOfLines={1}
                  className="max-w-full shrink text-xs font-t3-medium tabular-nums text-foreground"
                >
                  {index + 1}
                </Text>
              </View>
            )}
          </Pressable>
        );
      })}
    </View>
  );
  const legend = (
    <View>
      {pool.columns.map(({ account, window }, index) => {
        if (!window) return null;
        const segmentColor = normalizeProviderAccentColor(account.accentColor) ?? color;
        const remaining = remainingPercent(window);
        const used = usageLimitDisplayPercent(remaining, true);
        const credits = account.limits.resetCredits?.availableCount ?? 0;
        const reset = resetLabels(window, now, m);
        const resetsIn = reset?.full;
        return (
          <Pressable
            key={account.key}
            accessibilityRole="button"
            accessibilityLabel={
              showUsed
                ? resetsIn && credits
                  ? gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ used }}% used, ${{ resetsIn }}, ${plural(
                      { credits },
                      {
                        one: part`${{ credits }} reset credit banked`,
                        other: part`${{ credits }} reset credits banked`,
                      },
                    )}`
                  : resetsIn
                    ? gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ used }}% used, ${{ resetsIn }}`
                    : credits
                      ? gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ used }}% used, ${plural(
                          { credits },
                          {
                            one: part`${{ credits }} reset credit banked`,
                            other: part`${{ credits }} reset credits banked`,
                          },
                        )}`
                      : gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ used }}% used`
                : resetsIn && credits
                  ? gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ remaining }}% left, ${{ resetsIn }}, ${plural(
                      { credits },
                      {
                        one: part`${{ credits }} reset credit banked`,
                        other: part`${{ credits }} reset credits banked`,
                      },
                    )}`
                  : resetsIn
                    ? gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ remaining }}% left, ${{ resetsIn }}`
                    : credits
                      ? gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ remaining }}% left, ${plural(
                          { credits },
                          {
                            one: part`${{ credits }} reset credit banked`,
                            other: part`${{ credits }} reset credits banked`,
                          },
                        )}`
                      : gt`Segment ${{ index: index + 1 }}, ${{ account: accountName(account, m) }}, ${{ remaining }}% left`
            }
            accessibilityHint={gt`Show account details`}
            onPress={() => openAccount(account)}
            className="min-h-[44px] flex-row items-center gap-2 active:opacity-60"
          >
            <View className="relative size-5 items-center justify-center overflow-hidden rounded-md bg-subtle-strong">
              <View
                pointerEvents="none"
                className="absolute inset-0"
                style={{ backgroundColor: segmentColor, opacity: 0.35 }}
              />
              <Text className="text-xs font-t3-medium tabular-nums text-foreground">
                {index + 1}
              </Text>
            </View>
            <Text
              numberOfLines={1}
              className="min-w-0 flex-1 text-sm font-t3-medium text-foreground"
            >
              {accountName(account, m)}
            </Text>
            <Text className="text-sm font-t3-medium tabular-nums text-foreground">
              {usageLimitDisplayPercent(remainingPercent(window), showUsed)}%
            </Text>
            <View className="flex-row items-center gap-1">
              {resetsIn ? (
                <>
                  <SymbolView
                    name="arrow.clockwise"
                    size={12}
                    tintColorClassName="accent-foreground-muted"
                  />
                  <Text className="text-xs tabular-nums text-foreground-muted">
                    {reset?.compact}
                  </Text>
                </>
              ) : null}
              {credits ? (
                <>
                  {resetsIn ? <Text className="text-xs text-foreground-tertiary">·</Text> : null}
                  <SymbolView name="ticket" size={13} tintColorClassName="accent-icon" />
                  <Text className="text-xs font-t3-medium tabular-nums text-foreground">
                    {credits}
                  </Text>
                </>
              ) : null}
            </View>
          </Pressable>
        );
      })}
    </View>
  );
  if (wide) {
    return (
      <View className="flex-row items-center gap-6">
        <View className="w-44 gap-1">{summary}</View>
        <View className="min-w-0 flex-1 gap-1">
          {bar}
          {inlineLabels ? null : legend}
        </View>
      </View>
    );
  }
  return (
    <View className="gap-2">
      {summary}
      {bar}
      {legend}
    </View>
  );
}

/** One HTTP quota source's accounts and windows, such as the quota router's Antigravity copy. */
function HttpQuotaSourceCard({
  source,
  now,
}: {
  readonly source: HttpQuotaSource;
  readonly now: number;
}) {
  const m = useMessages();
  const gt = useGT();
  const colors = useProviderColors();
  return (
    <View className="gap-3 rounded-[24px] bg-grouped-card p-4">
      <Text className="text-base font-t3-medium text-foreground">{source.label}</Text>
      {source.quotaAccounts?.map((account) => (
        <View key={account.id} className="gap-1">
          <View className="flex-row items-start justify-between gap-3">
            <Text className="shrink text-sm font-t3-medium text-foreground">{account.label}</Text>
            {account.refreshable ? (
              <RefreshHttpQuota source={source} account={account} now={now} />
            ) : null}
          </View>
          {account.readAt !== undefined && Number.isFinite(Date.parse(account.readAt)) ? (
            <Text className="text-xs text-foreground-muted">
              {gt`Read ${{ age: formatCompactRelativeTime(account.readAt, m, now) }} ago · ${{
                time: new Date(account.readAt).toLocaleString(undefined, {
                  dateStyle: "medium",
                  timeStyle: "short",
                }),
              }}`}
            </Text>
          ) : null}
          {groupHttpQuotaWindows(account.windows).map(([group, windows]) => (
            <View key={group} className="gap-1.5 border-t border-border pt-2">
              {group ? (
                <Text className="text-xs font-t3-medium text-foreground">{group}</Text>
              ) : null}
              {windows.map((window) => (
                <WindowRow
                  key={window.id}
                  window={window}
                  color={account.providerInstanceId === "antigravity" ? colors.antigravity : null}
                  now={now}
                  compact
                />
              ))}
            </View>
          ))}
        </View>
      ))}
    </View>
  );
}

/** One provider's pooled limit windows, as one card. */
function PoolSection({
  pool,
  now,
  selectedEnvironmentIds,
  wide,
}: {
  readonly pool: ReturnType<typeof collectLimitPools>[number];
  readonly now: number;
  readonly selectedEnvironmentIds: ReadonlySet<EnvironmentId> | null;
  readonly wide: boolean;
}) {
  const m = useMessages();
  const gt = useGT();
  const colors = useProviderColors();
  const windows = displayLimitWindows(pool);
  const single = pool.accounts.length === 1 ? pool.accounts[0] : undefined;
  const provider = providerClients.get(pool.driver)?.label ?? pool.driver;
  const account = single && accountName(single, m);
  const count = single?.limits.resetCredits?.availableCount ?? 0;
  const credits =
    count > 0
      ? gt`${plural({ count }, { one: part`${{ count }} reset credit banked`, other: part`${{ count }} reset credits banked` })}`
      : undefined;
  const accountLabel = [provider, account === provider ? null : account, credits]
    .filter(Boolean)
    .join(", ");
  const heading = (
    <View className="min-w-0 grow shrink flex-row items-center gap-2">
      <ProviderIcon provider={pool.driver} size={20} />
      <View className="min-w-0 flex-1">
        <Text className="text-base font-t3-medium text-foreground">{provider}</Text>
        {account && account !== provider ? (
          <Text numberOfLines={1} className="text-sm text-foreground-muted">
            {account}
          </Text>
        ) : null}
      </View>
      {count > 0 ? (
        <View className="flex-row items-center gap-1" accessible accessibilityLabel={credits}>
          <SymbolView name="ticket" size={13} tintColorClassName="accent-icon" />
          <Text className="text-sm font-t3-medium tabular-nums text-foreground">{count}</Text>
        </View>
      ) : null}
    </View>
  );
  const rows = windows.map((window) => ({
    window,
    details: pool.driver === "cursor" ? cursorUsageWindowDetails(window.id, pool, m) : undefined,
  }));
  const inlineHeading = rows.length === 1 && rows[0]?.details?.label === null;
  return (
    <View className="gap-4 rounded-[24px] border-continuous bg-grouped-card p-4">
      {inlineHeading ? null : heading}
      {rows.map(({ window, details }) => (
        <PoolWindowRow
          key={`${window.kind}:${window.id}`}
          pool={window}
          color={colors[usageProviderKind(pool.driver) ?? "codex"]}
          now={now}
          environmentIds={selectedEnvironmentIds === null ? null : [...selectedEnvironmentIds]}
          heading={inlineHeading ? heading : null}
          accountLabel={accountLabel}
          label={details?.label}
          description={details?.description}
          wide={wide}
        />
      ))}
    </View>
  );
}

export function UsageLimitsSection({
  now,
  failedLabels,
  selectedEnvironmentIds,
  wide = false,
}: {
  readonly now: number;
  readonly failedLabels: readonly string[];
  readonly selectedEnvironmentIds: ReadonlySet<EnvironmentId> | null;
  readonly wide?: boolean;
}) {
  const presentations = useAtomValueWhileVisible(
    environmentPresentations.presentationsWithProvidersAtom,
    use(NativeWorkspaceTabActivityContext)?.active ?? true,
  );
  const selected =
    selectedEnvironmentIds === null
      ? presentations
      : new Map([...presentations].filter(([id]) => selectedEnvironmentIds.has(id)));
  const pools = collectLimitPools(collectLimitAccounts(selected), now);
  // Fork: Codex, Claude, Antigravity lead, with one Antigravity card (web uses the same rule).
  const arranged = arrangeUsageLimits(pools, collectHttpQuotaSources(selected), selected);
  const cards = orderByUsageDriver(
    [
      ...arranged.pools.map((pool) => ({ key: `pool:${pool.driver}`, driver: pool.driver, pool })),
      ...arranged.providerQuotaSources.map(({ source, driver }) => ({
        key: source.key,
        driver,
        pool: null,
        source,
      })),
    ],
    ({ driver }) => driver,
  );
  const codexCreditSources = collectCodexCreditPolicies(selected);
  const m = useMessages();
  const notices = collectLimitNotices(selected, m);
  const externalLinks = collectExternalUsageLinks(selected, m);
  const gt = useGT();
  return (
    <View className="gap-4">
      {cards.length === 0 &&
      notices.length === 0 &&
      failedLabels.length === 0 &&
      externalLinks.length === 0 &&
      arranged.otherQuotaSources.length === 0 &&
      codexCreditSources.length === 0 ? (
        <Text className="py-12 text-center text-base text-foreground-muted">
          {selected.size === 0
            ? gt`Select an environment to see limits.`
            : gt`No provider on the selected environments reports subscription limits.`}
        </Text>
      ) : null}
      {cards.map((card) =>
        card.pool ? (
          <PoolSection
            key={card.key}
            pool={card.pool}
            now={now}
            selectedEnvironmentIds={selectedEnvironmentIds}
            wide={wide}
          />
        ) : (
          <HttpQuotaSourceCard key={card.key} source={card.source} now={now} />
        ),
      )}
      {codexCreditSources.map((source) => (
        <CodexCreditProtection key={source.key} source={source} />
      ))}
      {arranged.otherQuotaSources.map((source) => (
        <HttpQuotaSourceCard key={source.key} source={source} now={now} />
      ))}
      {externalLinks.map((link) => (
        <View
          key={`${link.driver}:${link.url}`}
          className="gap-3 rounded-xl border border-border-subtle p-4"
        >
          <Text className="text-base font-t3-medium text-foreground">{link.label}</Text>
          <Text className="text-xs text-foreground-muted">{link.accounts.join(", ")}</Text>
          {link.message ? (
            <Text className="text-sm text-foreground-muted">{link.message}</Text>
          ) : null}
          <Pressable
            accessibilityRole="link"
            className="min-h-11 justify-center"
            onPress={() => void tryOpenExternalUrl(link.url)}
          >
            <Text className="text-sm font-t3-medium text-primary">
              <T>Manage usage</T>
            </Text>
          </Pressable>
        </View>
      ))}
      {[...selected].flatMap(([environmentId, presentation]) =>
        (presentation.serverConfig?.usageLimitSources ?? [])
          .filter(routesThreads)
          .map((source) => (
            <UsageRouting
              key={`${environmentId}:${source.id}`}
              environmentId={environmentId}
              source={source}
              label={
                selected.size > 1
                  ? `${presentation.entry.target.label} · ${source.label}`
                  : source.label
              }
            />
          )),
      )}
      {notices.length > 0 || failedLabels.length > 0 ? (
        <View
          accessible
          accessibilityRole="alert"
          accessibilityLiveRegion="polite"
          className="flex-row items-start gap-2 rounded-xl border border-warning-border bg-warning px-3.5 py-3"
        >
          <SymbolView
            name="exclamationmark.triangle"
            size={16}
            tintColorClassName="accent-warning-foreground"
          />
          <View className="min-w-0 flex-1 gap-0.5">
            {notices.map((notice) => (
              <Text key={notice} className="text-sm font-t3-medium text-warning-foreground">
                {notice}
              </Text>
            ))}
            {failedLabels.length > 0 ? (
              <Text className="text-sm font-t3-medium text-warning-foreground">
                <T>
                  <Var>{failedLabels.join(", ")}</Var> could not refresh limits. Showing the last
                  known values.
                </T>
              </Text>
            ) : null}
          </View>
        </View>
      ) : null}
    </View>
  );
}

type AccountScreenProps = StaticScreenProps<{
  accountKey: string;
  windowId: string;
  windowKind: LimitPoolWindow["kind"];
  environmentIds: readonly string[] | null;
}>;

export function UsageLimitAccountScreen({ route }: AccountScreenProps) {
  const insets = useSafeAreaInsets();
  const showUsed = useAtomValue(usageLimitsShowUsedAtom) === true;
  const presentations = useAtomValue(environmentPresentations.presentationsWithProvidersAtom);
  const { accountKey, windowId, windowKind, environmentIds } = route.params;
  const now = useNowMinuteMs();
  const selectedIds =
    environmentIds === null ? null : new Set(environmentIds.map((id) => EnvironmentId.make(id)));
  const selected =
    selectedIds === null
      ? presentations
      : new Map([...presentations].filter(([id]) => selectedIds.has(id)));
  const accounts = collectLimitAccounts(selected);
  const account = accounts.find((candidate) => candidate.key === accountKey);
  const pool = collectLimitPools(accounts, now)
    .find((candidate) => candidate.driver === account?.driver)
    ?.windows.find((candidate) => candidate.id === windowId && candidate.kind === windowKind);
  const window = pool?.members.find((member) => member.account.key === accountKey)?.window;
  const evenPace = window ? paceRemainingPercent(window, now) : null;
  const reset = pool?.resets.find((candidate) => candidate.member.account.key === accountKey);
  const locale = useLocale();
  const gt = useGT();
  const m = useMessages();
  return (
    <SettingsScreen title={gt({ context: "screen title" })`Account`}>
      <ScrollView
        contentInsetAdjustmentBehavior="automatic"
        contentContainerClassName="gap-5 p-5"
        contentContainerStyle={{ paddingBottom: insets.bottom + 24 }}
      >
        {!account || !window ? (
          <Text className="text-base text-foreground-muted">
            <T>This account is no longer reporting limits on the selected environments.</T>
          </Text>
        ) : (
          <>
            <View className="gap-2">
              <View className="flex-row items-center gap-2">
                <ProviderIcon provider={account.driver} size={24} />
                <Text className="flex-1 text-xl font-t3-bold text-foreground">
                  {account.displayName ??
                    providerClients.get(account.driver)?.label ??
                    account.driver}
                </Text>
              </View>
              {account.email ? <RedactedAccountLabel value={account.email} email /> : null}
              {account.plan ? (
                <Text selectable className="text-sm text-foreground-muted">
                  {account.plan}
                </Text>
              ) : null}
              {account.codexPrimedResets
                ?.filter(
                  (reset) => reset.claims_remaining > 0 && Date.parse(reset.expires_at) > now,
                )
                .map((reset) => (
                  <Text key={reset.source} className="text-sm text-foreground-muted">
                    {formatCodexPrimedReset(reset, locale, m)}
                  </Text>
                ))}
              {account.limits.usageCredits ? (
                <Text selectable className="text-sm text-foreground-muted">
                  {gt`Credits ${{ value: formatUsageCredits(account.limits.usageCredits, m) }}`}
                </Text>
              ) : null}
              {account.subscriptionEndsAt ? (
                <Text selectable className="text-sm text-foreground-muted">
                  {gt`Plan ends ${{
                    date: new Date(account.subscriptionEndsAt).toLocaleString(undefined, {
                      dateStyle: "medium",
                      timeStyle: "short",
                    }),
                  }}`}
                </Text>
              ) : null}
            </View>
            <View className="gap-3 rounded-[24px] border-continuous bg-grouped-card p-4">
              <Text className="text-sm font-t3-medium text-foreground">{window.label}</Text>
              <Text className="text-3xl font-t3-bold tabular-nums text-foreground">
                {showUsed ? (
                  <T>
                    <Var>{usageLimitDisplayPercent(remainingPercent(window), true)}</Var>% used
                  </T>
                ) : (
                  <T>
                    <Var>{remainingPercent(window)}</Var>% left
                  </T>
                )}
              </Text>
              {window.resetsAt ? (
                <Text selectable className="text-sm text-foreground-muted">
                  <T>
                    Resets{" "}
                    <Var>
                      {new Date(window.resetsAt).toLocaleString(undefined, {
                        dateStyle: "medium",
                        timeStyle: "short",
                      })}
                    </Var>
                  </T>
                </Text>
              ) : null}
              {evenPace !== null ? (
                <Text className="text-sm text-foreground-muted">
                  {showUsed ? (
                    <T>
                      Even pace: <Var>{usageLimitDisplayPercent(evenPace, true)}</Var>% used by now
                    </T>
                  ) : (
                    <T>
                      Even pace: <Var>{evenPace}</Var>% left by now
                    </T>
                  )}
                </Text>
              ) : null}
              {reset && reset.restoresPercent > 0 ? (
                <Text className="text-sm text-foreground-muted">
                  <T>
                    Restores <Var>{reset.restoresPercent}</Var>% of the pool
                  </T>
                </Text>
              ) : null}
            </View>
            <View className="gap-2 rounded-[24px] border-continuous bg-grouped-card p-4">
              <Text className="text-sm font-t3-medium text-foreground">
                {account.environments.length
                  ? gt({ context: "heading for environments signed in to the account" })`Signed in`
                  : gt({ context: "heading for where account limits come from" })`Source`}
              </Text>
              {account.environments.length ? (
                account.environments.map((environment) => (
                  <Text key={environment.environmentId} className="text-sm text-foreground-muted">
                    {environment.label}
                  </Text>
                ))
              ) : (
                <Text className="text-sm text-foreground-muted">{account.sourceLabel}</Text>
              )}
            </View>
            {account.redeem && account.limits.resetCredits ? (
              <View className="gap-3 rounded-[24px] border-continuous bg-grouped-card p-4">
                <Text className="text-sm font-t3-medium text-foreground">
                  <T>Reset credits</T>
                </Text>
                <ResetCredits
                  key={account.key}
                  environmentId={account.redeem.environmentId}
                  input={account.redeem.input}
                  credits={account.limits.resetCredits}
                  now={now}
                />
              </View>
            ) : null}
          </>
        )}
      </ScrollView>
    </SettingsScreen>
  );
}
