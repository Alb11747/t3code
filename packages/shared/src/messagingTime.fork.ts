export type MessagingAge = { value: number; unit: "s" | "min" | "h" | "d" };

export function messagingAge(sentAt: number, deliveredAt: number): MessagingAge {
  const seconds = Math.max(0, Math.floor((deliveredAt - sentAt) / 1_000));
  if (seconds < 60) return { value: seconds, unit: "s" };
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return { value: minutes, unit: "min" };
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return { value: hours, unit: "h" };
  return { value: Math.floor(hours / 24), unit: "d" };
}
