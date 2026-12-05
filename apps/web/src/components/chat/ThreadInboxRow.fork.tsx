import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { turnItemDetailRevision } from "@t3tools/client-runtime/work-log/item-detail";
import {
  inboxMessageCount,
  isThreadInboxNotice,
  reportingThreadNoticePresentation,
} from "@t3tools/client-runtime/work-log/presentation";
import { T, useMessages } from "gt-react";
import { BotIcon, ChevronDownIcon, ExternalLinkIcon } from "lucide-react";
import { use, useState } from "react";

import { cn } from "~/lib/utils";
import { useThreadShell } from "../../state/entities";
import { useTurnItemDetail } from "../../state/queries";
import ChatMarkdown from "../ChatMarkdown";
import { InlineButton } from "../ui/button";
import { Collapsible, CollapsiblePanel, CollapsibleTrigger } from "../ui/collapsible";
import { EnvironmentSubagentAvatar } from "./V2LifecycleRow";
import { TimelineRowTimestamp } from "./TimelineRowParts";
import { TimelineRowCtx, type TimelineWorkEntry } from "./timelineRowContext";

export function ThreadInboxRow({ entry }: { readonly entry: TimelineWorkEntry }) {
  const ctx = use(TimelineRowCtx);
  const resolve = useMessages();
  const [expanded, setExpanded] = useState(false);
  const row = entry.projectedItem;
  const item = row?.item;
  const notice = isThreadInboxNotice(item) ? item : undefined;
  const source = notice?.source;
  const threadId = source?.kind === "agent_fyi" ? source.threadId : source?.childThreadId;
  const environmentId = source?.environmentId ?? ctx.activeThreadEnvironmentId;
  const sender = useThreadShell(
    threadId === undefined ? null : scopeThreadRef(environmentId, threadId),
  );
  const detail = useTurnItemDetail(
    row && notice?.detailTruncated === true && expanded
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
  const content =
    detail.data?.item?.type === "notification" ? detail.data.item.detail : notice.detail;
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
            {notice.fyiCount === undefined ? (
              <T>FYI</T>
            ) : (
              inboxMessageCount(notice.fyiCount, resolve)
            )}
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
      <TimelineRowTimestamp
        createdAt={entry.createdAt}
        timestampFormat={ctx.timestampFormat}
        alwaysVisible
      />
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
            {content !== undefined ? (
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
