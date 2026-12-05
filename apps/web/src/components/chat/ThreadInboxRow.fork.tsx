import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { turnItemDetailRevision } from "@t3tools/client-runtime/work-log/item-detail";
import {
  inboxFyiHint,
  inboxMessageCount,
  inboxTimeLabel,
  isThreadInboxNotice,
  reportingThreadNoticePresentation,
} from "@t3tools/client-runtime/work-log/presentation";
import { T, useMessages } from "gt-react";
import { BotIcon, ChevronDownIcon, ExternalLinkIcon, InfoIcon } from "lucide-react";
import { use, useState } from "react";

import { cn } from "~/lib/utils";
import { useFormattingLocale } from "../../i18n/I18nProvider";
import { useThreadShell } from "../../state/entities";
import { useTurnItemDetail } from "../../state/queries";
import ChatMarkdown from "../ChatMarkdown";
import { Badge } from "../ui/badge";
import { InlineButton } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { Collapsible, CollapsiblePanel, CollapsibleTrigger } from "../ui/collapsible";
import { EnvironmentSubagentAvatar } from "./V2LifecycleRow";
import { TimelineRowTimestamp } from "./TimelineRowParts";
import { TimelineRowCtx, type TimelineWorkEntry } from "./timelineRowContext";

const fyiRowClass = "rounded-md border-l-3 border-info bg-info/8 dark:bg-info/12";

function FyiBadge() {
  const resolve = useMessages();
  return (
    <SharedTooltipTrigger
      label={resolve(inboxFyiHint)}
      render={<Badge size="sm" variant="info-solid" tabIndex={0} />}
    >
      <InfoIcon aria-hidden />
      <T>FYI</T>
    </SharedTooltipTrigger>
  );
}

export function ThreadInboxRow({
  entry,
  inGroup = false,
}: {
  readonly entry: TimelineWorkEntry;
  readonly inGroup?: boolean;
}) {
  const ctx = use(TimelineRowCtx);
  const resolve = useMessages();
  const locale = useFormattingLocale();
  const clock = { locale, timestampFormat: ctx.timestampFormat };
  const [expanded, setExpanded] = useState(false);
  const row = entry.projectedItem;
  const item = row?.item;
  const notice = isThreadInboxNotice(item) ? item : undefined;
  const source = notice?.source;
  const standaloneFyi = source?.kind === "agent_fyi" && !inGroup && (notice?.fyiCount ?? 1) === 1;
  const threadId = source?.kind === "agent_fyi" ? source.threadId : source?.childThreadId;
  const environmentId = source?.environmentId ?? ctx.activeThreadEnvironmentId;
  const sender = useThreadShell(
    threadId === undefined ? null : scopeThreadRef(environmentId, threadId),
  );
  const detail = useTurnItemDetail(
    row && notice?.detailTruncated === true && (expanded || standaloneFyi)
      ? {
          environmentId: ctx.activeThreadEnvironmentId,
          threadId: row.sourceThreadId,
          itemId: row.sourceItemId,
          revision: turnItemDetailRevision(notice),
        }
      : null,
    ctx.turnItemSource?.detail,
  );
  if (notice === undefined) return null;
  const presentation = reportingThreadNoticePresentation(notice, sender?.title, resolve);
  const fyi = notice.source.kind === "agent_fyi";
  const title =
    presentation?.title ?? (threadId === undefined ? undefined : (sender?.title ?? notice.summary));
  const outcome = presentation?.statusLabel;
  const preview = presentation?.detail ?? notice.preview;
  const canExpand =
    notice.detailTruncated === true ||
    ((fyi || notice.completedTurns !== undefined) && Boolean(notice.detail));
  const displayNotice = detail.data?.item?.type === "notification" ? detail.data.item : notice;
  const content = displayNotice.detail;
  const sentTime = inboxTimeLabel(
    notice.inboxSentAt,
    notice.inboxDeliveredAt,
    resolve,
    standaloneFyi,
    clock,
  );
  const open = () => {
    if (threadId !== undefined) ctx.onOpenThread(threadId, source?.environmentId);
  };
  const avatar = sender?.providerInstanceId ? (
    <EnvironmentSubagentAvatar
      environmentId={environmentId}
      providerInstanceId={sender.providerInstanceId}
      status={presentation?.status ?? undefined}
    />
  ) : (
    <BotIcon aria-hidden className="size-4 shrink-0 text-icon-muted" />
  );
  if (standaloneFyi) {
    const body =
      displayNotice.inboxEntries?.find(({ kind }) => kind === "fyi")?.text ?? content ?? preview;
    return (
      <div className={cn(fyiRowClass, "px-3 py-2")}>
        <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs">
          <FyiBadge />
          {title ? <span className="font-medium">{title}</span> : null}
          {sentTime ? <span className="text-muted-foreground tabular-nums">{sentTime}</span> : null}
          {threadId === undefined ? null : (
            <InlineButton onClick={open}>
              <ExternalLinkIcon aria-hidden className="size-3.5" />
              <span className="sr-only">
                <T>Open chat</T>
              </span>
            </InlineButton>
          )}
        </div>
        {body ? <ChatMarkdown text={body} cwd={ctx.markdownCwd} parseRawHtml={false} /> : null}
        {detail.error || detail.data?.item === null ? <T>Message unavailable.</T> : null}
      </div>
    );
  }
  const label = (
    <>
      {avatar}
      <span className="min-w-0 flex-1">
        {fyi ? (
          <span className="block truncate text-xs">
            {title ? (
              <>
                <span className="font-medium">{title}</span> ·{" "}
              </>
            ) : null}
            {inboxMessageCount(notice.fyiCount ?? 1, resolve)}
            {preview ? <> · {preview}</> : null}
          </span>
        ) : (
          <>
            <span className="block truncate text-xs font-medium">{title}</span>
            {preview ? (
              <span className="block truncate text-2xs text-muted-foreground">{preview}</span>
            ) : null}
          </>
        )}
      </span>
      {outcome ? (
        <span
          className={cn(
            "shrink-0 text-xs text-muted-foreground",
            presentation?.status === "failed" && "text-destructive",
          )}
        >
          {outcome}
        </span>
      ) : null}
      {sentTime !== undefined ? (
        <span className="shrink-0 text-xs text-muted-foreground tabular-nums">{sentTime}</span>
      ) : (
        <TimelineRowTimestamp
          createdAt={entry.createdAt}
          timestampFormat={ctx.timestampFormat}
          alwaysVisible
        />
      )}
    </>
  );
  const rowClass =
    "flex min-w-0 flex-1 items-center gap-2 rounded-md px-2 py-2 text-left text-foreground/85 hover:bg-muted/60";
  if (!canExpand) {
    return threadId === undefined ? (
      <div className={rowClass}>{label}</div>
    ) : (
      <button type="button" className={cn("w-full", rowClass)} onClick={open}>
        {label}
      </button>
    );
  }
  return (
    <Collapsible
      open={expanded}
      onOpenChange={(next) => {
        ctx.onToggleWorkEntry(entry.id);
        setExpanded(next);
      }}
    >
      <div className="flex items-center">
        <CollapsibleTrigger className={rowClass}>
          {label}
          <ChevronDownIcon
            aria-hidden
            className={cn("size-3.5 shrink-0 text-icon-muted", expanded && "rotate-180")}
          />
        </CollapsibleTrigger>
        {threadId !== undefined ? (
          <InlineButton onClick={open}>
            <ExternalLinkIcon aria-hidden className="size-3.5" />
            <span className="sr-only">
              <T>Open chat</T>
            </span>
          </InlineButton>
        ) : null}
      </div>
      <CollapsiblePanel animate={false}>
        {expanded ? (
          <div className="px-3 pt-1 pb-3 text-sm">
            {displayNotice.inboxEntries !== undefined ? (
              <div className="grid gap-2">
                {displayNotice.inboxEntries.map((item) => {
                  if (item.kind === "omitted") {
                    return (
                      <p key={item.messageId} className="text-xs text-muted-foreground">
                        {item.text}
                      </p>
                    );
                  }
                  const time = inboxTimeLabel(
                    item.sentAt,
                    notice.inboxDeliveredAt,
                    resolve,
                    false,
                    clock,
                  );
                  return (
                    <div
                      key={item.messageId}
                      className={cn("px-2 py-1.5", item.kind === "fyi" && fyiRowClass)}
                    >
                      <div className="mb-1 flex flex-wrap items-center gap-x-2 text-xs">
                        {item.kind === "fyi" ? (
                          <FyiBadge />
                        ) : (
                          <span>
                            <T>Turn finished</T>
                            {item.prompt ? <> · ← {item.prompt}</> : null}
                          </span>
                        )}
                        {time ? (
                          <span className="text-muted-foreground tabular-nums">{time}</span>
                        ) : null}
                      </div>
                      <ChatMarkdown text={item.text} cwd={ctx.markdownCwd} parseRawHtml={false} />
                    </div>
                  );
                })}
              </div>
            ) : content !== undefined ? (
              <ChatMarkdown text={content} cwd={ctx.markdownCwd} parseRawHtml={false} />
            ) : detail.error || detail.data?.item === null ? (
              <T>Message unavailable.</T>
            ) : (
              <T>Loading…</T>
            )}
          </div>
        ) : null}
      </CollapsiblePanel>
    </Collapsible>
  );
}
