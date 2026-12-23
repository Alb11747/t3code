// oxlint-disable effecttsgo/global-date -- "today" and "tomorrow" follow the device's local calendar and Intl labels.
import { msg } from "gt-i18n";
import type { M } from "gt-i18n";

const localDay = (date: Date) =>
  Math.floor((date.getTime() - date.getTimezoneOffset() * 60_000) / 86_400_000);

/**
 * Fork: a future time as web's `formatUpcomingTimestamp` shows it (the time today, "tomorrow at"
 * the time, else the date and time), in the device's locale and clock, since the mobile
 * apps have no timestamp-format setting.
 */
export function formatUpcomingTime(iso: string, nowMs: number, resolve: M): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "";
  const time = date.toLocaleTimeString(undefined, { hour: "numeric", minute: "2-digit" });
  const days = localDay(date) - localDay(new Date(nowMs));
  if (days === 0) return time;
  if (days === 1) return resolve(msg`tomorrow at ${{ time }}`);
  return date.toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
  });
}
