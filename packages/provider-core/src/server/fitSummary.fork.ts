import type { OrchestrationV2HistoricalMessage } from "@t3tools/contracts/orchestrationV2";

// Both renderers escape text, so measure the same serialized form as the other history.
// Keep at least half the remaining space for recent activity after the newest request and reply.
export function fitSummary(
  message: OrchestrationV2HistoricalMessage,
  remaining: number,
  cost: (value: OrchestrationV2HistoricalMessage) => number,
) {
  const limit = Math.floor(remaining / 2);
  if (cost(message) <= limit) return message;
  const shortened = (length: number) => ({
    ...message,
    text:
      message.text.slice(0, length).replace(/[\uD800-\uDBFF]$/u, "") +
      "\n[Summary shortened to fit the handoff.]",
  });
  let low = 0;
  let high = Math.min(limit, message.text.length);
  while (low < high) {
    const middle = Math.ceil((low + high) / 2);
    if (cost(shortened(middle)) <= limit) low = middle;
    else high = middle - 1;
  }
  return low > message.text.indexOf("\n") + 1 ? shortened(low) : undefined;
}
