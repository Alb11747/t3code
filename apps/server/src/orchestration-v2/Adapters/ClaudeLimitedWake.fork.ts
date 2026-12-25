import type { SDKMessage, SDKResultMessage } from "@anthropic-ai/claude-agent-sdk";

/** Whether a result shows that Claude's model answered a prompt, unlike a local command or /compact. */
export const claudeModelAnswered = (result: SDKResultMessage | undefined): boolean =>
  result?.subtype === "success" && result.local_command == null && result.num_turns > 0;

const isRefusalFrame = (message: SDKMessage): boolean =>
  message.type === "rate_limit_event" ||
  (message.type === "assistant" &&
    message.parent_tool_use_id === null &&
    message.error !== undefined);

/**
 * The frames of buffered wakes that only say the usage limit refused them: each such wake's result,
 * rate limits and error replies. Other frames of the wake, such as its notice, are left out.
 */
export function claudeWakeRefusalFrames(
  messages: ReadonlyArray<SDKMessage>,
  isLimitResult: (result: SDKResultMessage, rateLimited: boolean) => boolean,
): ReadonlyArray<SDKMessage> {
  const refusals: Array<SDKMessage> = [];
  let wake: Array<SDKMessage> = [];
  for (const message of messages) {
    if (message.type !== "result") {
      if (isRefusalFrame(message)) wake.push(message);
      continue;
    }
    const rateLimited = wake.some(
      (entry) => entry.type === "assistant" && entry.error === "rate_limit",
    );
    if (isLimitResult(message, rateLimited)) refusals.push(...wake, message);
    wake = [];
  }
  return refusals;
}
