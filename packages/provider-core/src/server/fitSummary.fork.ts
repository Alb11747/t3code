import type { OrchestrationV2HistoricalMessage } from "@t3tools/contracts/orchestrationV2";

export const SUMMARY_BYTES = 100_000;

// Both renderers escape text, so measure the same serialized form as the other history.
// The caller has already reserved the newest instruction and reply.
export function fitSummary(
  message: OrchestrationV2HistoricalMessage,
  remaining: number,
  cost: (value: OrchestrationV2HistoricalMessage) => number,
) {
  const limit = Math.min(SUMMARY_BYTES, remaining);
  if (cost(message) <= limit) return message;
  // Keep the latest work and next steps at the end, even on a second trim.
  const shortened = (length: number) => ({
    ...message,
    text:
      message.text.slice(0, Math.ceil(length / 2)).replace(/[\uD800-\uDBFF]$/u, "") +
      "\n[Summary shortened to fit the handoff.]\n" +
      message.text
        .slice(message.text.length - Math.floor(length / 2))
        .replace(/^[\uDC00-\uDFFF]/u, ""),
  });
  let low = 0;
  let high = Math.min(limit, message.text.length);
  while (low < high) {
    const middle = Math.ceil((low + high) / 2);
    if (cost(shortened(middle)) <= limit) low = middle;
    else high = middle - 1;
  }
  return Math.ceil(low / 2) > message.text.indexOf("\n") + 1 ? shortened(low) : undefined;
}
