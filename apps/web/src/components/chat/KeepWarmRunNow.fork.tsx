import { msg, T, useGT, useMessages } from "gt-react";
import type {
  ClaudeKeepWarmActionInput,
  ClaudeKeepWarmHold,
  UsageLimitSourceAccount,
} from "@t3tools/contracts";
import type { KeepWarmRunNow } from "@t3tools/client-runtime/state/claudeKeepWarm";
import type { TimestampFormat } from "@t3tools/contracts/settings";
import { ChevronDownIcon } from "lucide-react";
import { type ReactNode, useId, useState } from "react";

import { useNowMinute } from "../../hooks/useNowMinute";
import type { MessageResolver } from "../../i18n/messages";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { Button } from "../ui/button";
import { Group, GroupSeparator } from "../ui/group";
import { Input } from "../ui/input";
import {
  NumberField,
  NumberFieldDecrement,
  NumberFieldGroup,
  NumberFieldIncrement,
  NumberFieldInput,
} from "../ui/number-field";
import { Popover, PopoverPopup, PopoverTitle, PopoverTrigger } from "../ui/popover";
import { Radio, RadioGroup } from "../ui/radio-group";
import { Switch } from "../ui/switch";
import { Toggle, ToggleGroup } from "../ui/toggle-group";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import { composerFloatingLayerProps } from "./composerEventScope";
import { accountWindows } from "./threadAccountChoice.fork";

const HOUR_MS = 60 * 60_000;
// The router refuses a release that ends more than a week ahead.
const MAX_RELEASE_MS = 7 * 24 * HOUR_MS;

export type RunNowOptions = Omit<ClaudeKeepWarmActionInput, "threadId" | "action">;

interface RunNowProps {
  readonly runNow: KeepWarmRunNow;
  readonly hold: { readonly resetAt: string; readonly window?: "7d" | undefined };
  /** The account the turn waits on, when the hub lists it. */
  readonly account: UsageLimitSourceAccount | undefined;
  readonly accountCount: number;
  readonly timestampFormat: TimestampFormat;
  readonly disabled: boolean;
  readonly onRun: (options: RunNowOptions) => void;
}

/**
 * Fork: Run now in one click until the reset, with the rarer choices behind the arrow. Without a
 * known reset there is no safe default, so the button opens the choices instead.
 */
export function RunNowControl(props: RunNowProps) {
  const gt = useGT();
  const messages = useMessages();
  const { runNow, hold, timestampFormat, disabled, onRun } = props;
  const [open, setOpen] = useState(false);
  const resetTime = formatUpcomingTimestamp(
    hold.resetAt,
    timestampFormat,
    undefined,
    undefined,
    messages,
  );
  const choices = (trigger: ReactNode) => (
    <Popover open={open} onOpenChange={setOpen}>
      {trigger}
      <PopoverPopup {...composerFloatingLayerProps} side="top" align="end" width="md">
        <RunNowForm {...props} resetTime={resetTime} />
      </PopoverPopup>
    </Popover>
  );
  if (runNow.kind === "override" && !runNow.untilReset) {
    return choices(
      <PopoverTrigger disabled={disabled} render={<Button size="xs" variant="outline" />}>
        <T>Run now…</T>
      </PopoverTrigger>,
    );
  }
  const run = (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button
            size="xs"
            variant="outline"
            disabled={disabled}
            onClick={() => onRun({ untilReset: true })}
          >
            <T>Run now</T>
          </Button>
        }
      />
      <TooltipPopup side="top">
        {gt`Skips the router's reserve until the reset, ${{ time: resetTime }}. If the account runs out before then, the thread can move to another account.`}
      </TooltipPopup>
    </Tooltip>
  );
  if (runNow.kind === "until_reset") return run;
  return (
    <Group aria-label={gt`Run now`}>
      {run}
      <GroupSeparator />
      {choices(
        <PopoverTrigger
          disabled={disabled}
          render={<Button size="icon-xs" variant="outline" aria-label={gt`Run now options`} />}
        >
          <ChevronDownIcon />
        </PopoverTrigger>,
      )}
    </Group>
  );
}

/** Fork: the same choices for a Run now that is on, filled with its end and limits. */
export function ChangeRunNowControl(
  props: Omit<RunNowProps, "runNow" | "hold"> & { readonly hold: ClaudeKeepWarmHold },
) {
  const [open, setOpen] = useState(false);
  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger disabled={props.disabled} render={<Button size="xs" variant="outline" />}>
        <T>Change…</T>
      </PopoverTrigger>
      <PopoverPopup {...composerFloatingLayerProps} side="top" align="end" width="md">
        <RunNowForm
          {...props}
          // The router refuses "until the reset" for a running thread without a blocking reset.
          runNow={{ kind: "override", untilReset: false }}
          resetTime=""
          running={props.hold}
          onRun={(options) => {
            setOpen(false);
            props.onRun(options);
          }}
        />
      </PopoverPopup>
    </Popover>
  );
}

type Until = "reset" | "hour" | "time" | "forever";

/** A `datetime-local` value in the browser's own time zone. */
function localDateTime(ms: number): string {
  const date = new Date(ms);
  return new Date(ms - date.getTimezoneOffset() * 60_000).toISOString().slice(0, 16);
}

function RunNowForm(
  props: RunNowProps & {
    readonly resetTime: string;
    /** The Run now in force, when this form changes it. */
    readonly running?: ClaudeKeepWarmHold;
  },
) {
  const gt = useGT();
  const messages = useMessages();
  const { runNow, hold, account, accountCount, timestampFormat, disabled, onRun, running } = props;
  const now = Date.parse(`${useNowMinute()}:00Z`);
  const resetKnown = runNow.kind === "override" && runNow.untilReset;
  const [until, setUntil] = useState<Until>(
    running?.permanent
      ? "forever"
      : running?.overrideUntil
        ? "time"
        : resetKnown
          ? "reset"
          : "hour",
  );
  const [initialEnd] = useState(() =>
    running?.overrideUntil ? Date.parse(running.overrideUntil) : Date.now() + 4 * HOUR_MS,
  );
  const [time, setTime] = useState(() => localDateTime(initialEnd));
  const [percent, setPercent] = useState<number | null>(running?.maxUsedPercent ?? 100);
  const [overall, setOverall] = useState(running?.scope === "overall");
  const [coordinatorsFirst, setCoordinatorsFirst] = useState(running?.tier === "priority");
  const usageId = useId();
  const usageErrorId = useId();
  const timeErrorId = useId();
  const coordinatorId = useId();

  const at = (ms: number) =>
    formatUpcomingTimestamp(
      new Date(ms).toISOString(),
      timestampFormat,
      undefined,
      undefined,
      messages,
    );
  // The field has no seconds, so an end left as it was keeps its own.
  const chosenAt = time === localDateTime(initialEnd) ? initialEnd : new Date(time).getTime();
  const badTime = until === "time" && !(chosenAt > now && chosenAt <= now + MAX_RELEASE_MS);
  // 100% is the account's own limit, so it needs no ceiling of its own.
  const ceiling = percent === null || percent >= 100 ? null : percent;
  const { session, weekly } = account
    ? accountWindows(account)
    : { session: undefined, weekly: undefined };
  // The router compares both windows, so the fuller one decides.
  const used = Math.max(session?.usedPercent ?? 0, weekly?.usedPercent ?? 0);
  const alreadyAbove = ceiling !== null && !overall && used > ceiling;

  return (
    <form
      className="flex flex-col gap-3 text-sm"
      onSubmit={(event) => {
        event.preventDefault();
        if (disabled || badTime || alreadyAbove) return;
        onRun({
          ...(until === "reset"
            ? { untilReset: true }
            : until === "forever"
              ? { permanent: true }
              : {
                  expiresAt: new Date(
                    until === "hour" ? Date.now() + HOUR_MS : chosenAt,
                  ).toISOString(),
                }),
          ...(coordinatorsFirst
            ? { tier: "priority" as const }
            : running
              ? { tier: "full" as const }
              : {}),
          ...(ceiling === null
            ? {}
            : { maxUsedPercent: ceiling, scope: overall ? "overall" : "account" }),
        });
      }}
    >
      <PopoverTitle>
        <T>Run now until</T>
      </PopoverTitle>
      <RadioGroup
        aria-label={gt`Run now until`}
        value={until}
        onValueChange={(value) => setUntil(value as Until)}
      >
        <div className="flex flex-col gap-1">
          {resetKnown ? (
            <UntilOption
              value="reset"
              label={hold.window === "7d" ? gt`The weekly reset` : gt`The 5-hour reset`}
              time={props.resetTime}
            />
          ) : null}
          <UntilOption value="hour" label={gt`One hour from now`} time={at(now + HOUR_MS)} />
          <UntilOption value="time" label={gt`A time you choose`} />
          {until === "time" ? (
            <div className="flex flex-col gap-1 ps-6">
              <Input
                nativeInput
                size="sm"
                type="datetime-local"
                aria-label={gt`End time`}
                aria-invalid={badTime}
                aria-describedby={badTime ? timeErrorId : undefined}
                min={localDateTime(now)}
                max={localDateTime(now + MAX_RELEASE_MS)}
                value={time}
                onChange={(event) => setTime(event.target.value)}
              />
              {badTime ? (
                <p id={timeErrorId} className="text-xs text-destructive-foreground">
                  <T>Choose a time in the next 7 days.</T>
                </p>
              ) : null}
            </div>
          ) : null}
          <UntilOption value="forever" label={gt`You turn it off`} />
        </div>
      </RadioGroup>
      <div className="flex flex-col gap-3 border-t pt-3">
        <div className="flex flex-col gap-1.5">
          <div className="flex items-center justify-between gap-3">
            <label htmlFor={usageId}>
              <T>Stop at</T>
            </label>
            <NumberField
              id={usageId}
              size="sm"
              className="w-36 shrink-0"
              min={1}
              max={100}
              format={{ style: "unit", unit: "percent" }}
              value={percent}
              onValueChange={setPercent}
            >
              <NumberFieldGroup>
                <NumberFieldDecrement aria-label={gt`Decrease`} />
                <NumberFieldInput
                  aria-invalid={alreadyAbove}
                  aria-describedby={alreadyAbove ? usageErrorId : undefined}
                />
                <NumberFieldIncrement aria-label={gt`Increase`} />
              </NumberFieldGroup>
            </NumberField>
          </div>
          <p className="text-xs text-muted-foreground">
            {ceiling === null
              ? gt`100% is the account's own limit.`
              : overall
                ? gt`Counts what all Claude accounts have used.`
                : usedText(session?.usedPercent, weekly?.usedPercent, messages)}
          </p>
          {ceiling !== null && accountCount > 1 ? (
            <ToggleGroup
              aria-label={gt`Which usage counts`}
              value={[overall ? "overall" : "account"]}
              onValueChange={([value]) => {
                if (value !== undefined) setOverall(value === "overall");
              }}
            >
              <Toggle value="account">
                <T>This account</T>
              </Toggle>
              <Toggle value="overall">
                <T>All accounts</T>
              </Toggle>
            </ToggleGroup>
          ) : null}
          {alreadyAbove ? (
            <p id={usageErrorId} className="text-xs text-destructive-foreground">
              {gt`The account is already at ${{ percent: Math.round(used) }}%, so nothing would run.`}
            </p>
          ) : null}
        </div>
        <div className="flex items-center justify-between gap-3">
          <label htmlFor={coordinatorId} className="flex min-w-0 flex-col">
            <span>
              <T>Priority threads go first</T>
            </span>
            <span className="text-xs text-muted-foreground">
              <T>Still waits when one needs this account.</T>
            </span>
          </label>
          <Switch
            id={coordinatorId}
            size="sm"
            checked={coordinatorsFirst}
            onCheckedChange={setCoordinatorsFirst}
          />
        </div>
      </div>
      <div className="flex items-end justify-between gap-3 border-t pt-3">
        <p className="text-xs text-muted-foreground">
          <T>If the account runs out, the thread can move to another account.</T>
        </p>
        <Button type="submit" size="sm" disabled={disabled || badTime || alreadyAbove}>
          {running ? <T>Save</T> : <T>Run now</T>}
        </Button>
      </div>
    </form>
  );
}

function usedText(
  session: number | undefined,
  weekly: number | undefined,
  resolve: MessageResolver,
): string {
  const parts = [
    session === undefined ? null : resolve(msg`5-hour ${{ percent: Math.round(session) }}%`),
    weekly === undefined ? null : resolve(msg`weekly ${{ percent: Math.round(weekly) }}%`),
  ].filter((part) => part !== null);
  return parts.length === 0
    ? resolve(msg("Counts both the 5-hour and weekly limit."))
    : resolve(msg`Used now: ${{ usage: parts.join(" · ") }}`);
}

function UntilOption(props: {
  readonly value: Until;
  readonly label: string;
  readonly time?: string;
}) {
  return (
    <label className="flex min-h-6 items-center gap-2">
      <Radio value={props.value} />
      <span className="min-w-0 flex-1 truncate">{props.label}</span>
      {props.time ? (
        <span className="shrink-0 text-xs text-muted-foreground tabular-nums">{props.time}</span>
      ) : null}
    </label>
  );
}
