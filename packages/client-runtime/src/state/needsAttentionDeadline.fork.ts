import type { ThreadNeedsAttention } from "@t3tools/contracts/threadNeedsAttention.fork";
import { msg, type M } from "gt-i18n";

import { formatCompactRelativeElapsed } from "../relativeTime.ts";
import type { ThreadListStatus } from "./threadStatus.ts";

/** The deadline a row shows after its status, or null when its status is not the mark's. */
export const rowNeedsAttentionDeadline = (
  status: ThreadListStatus,
  thread: {
    readonly source?:
      | { readonly needsAttention?: ThreadNeedsAttention | null | undefined }
      | undefined;
  },
): string | null =>
  status === "action" ? (thread.source?.needsAttention?.deadline ?? null) : null;

/** What follows "Needs you" while the mark has a deadline: "· 5h left", then "· Overdue". */
export function needsAttentionTimeLeft(deadline: string, nowMs: number, resolve: M): string {
  const leftMs = Date.parse(deadline) - nowMs;
  if (Number.isNaN(leftMs)) return "";
  if (leftMs <= 0) return `· ${resolve(msg({ context: "a deadline has passed" })`Overdue`)}`;
  const time = formatCompactRelativeElapsed(Math.max(leftMs, 60_000), resolve);
  return `· ${resolve(msg({ context: "time until a deadline, such as 5h left" })`${{ time }} left`)}`;
}
