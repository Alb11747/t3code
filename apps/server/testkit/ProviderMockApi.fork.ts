// oxlint-disable effecttsgo/node-builtin-import -- the mock refuses proxy tunnels, which only the raw Node server exposes.
import * as NodeHttp from "node:http";
import * as NodeTimersPromises from "node:timers/promises";

import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";

/** Every key and token the mock accepts, so a real one on this machine fails the test. */
export const MOCK_API_KEY = "t3-mock-api-key";
export const MOCK_SUMMARY = "The mock's summary of the chat.";

const PROMPT = /T3TEST ([a-z]+)/g;
// How each CLI asks for a summary. Other wording leaves MOCK_SUMMARY out, which the tests report.
const COMPACTION_REQUEST = /create a detailed summary|CONTEXT CHECKPOINT COMPACTION/;
const TOOL_CALL_DELAY_MS = 50;
const MAX_TOOL_CALLS = 400;

/** The text of a test message. The mock answers its name. */
export const mockPrompt = (name: string) => `T3TEST ${name}`;
export const mockAnswer = (name: string) => `Mock answer to ${name}.`;

export interface MockModelRequest {
  /** The newest test message in the request, "compaction", or "wake" for a finished command. */
  readonly prompt: string;
  /** The conversation as the CLI sent it. */
  readonly conversation: string;
}

type Reply =
  | { readonly text: string }
  | { readonly toolCall: string; readonly background?: string };

const claudeEvents = (id: string, model: unknown, reply: Reply) => {
  const isTool = "toolCall" in reply;
  return [
    {
      type: "message_start",
      message: {
        id,
        type: "message",
        role: "assistant",
        model,
        content: [],
        stop_reason: null,
        stop_sequence: null,
        usage: { input_tokens: 10, output_tokens: 1 },
      },
    },
    {
      type: "content_block_start",
      index: 0,
      content_block: isTool
        ? {
            type: "tool_use",
            id: reply.toolCall,
            name: reply.background === undefined ? "Read" : "Bash",
            input: {},
          }
        : { type: "text", text: "" },
    },
    {
      type: "content_block_delta",
      index: 0,
      delta: isTool
        ? {
            type: "input_json_delta",
            partial_json: JSON.stringify(
              reply.background === undefined
                ? { file_path: "/t3-mock-missing-file" }
                : { command: reply.background, run_in_background: true },
            ),
          }
        : { type: "text_delta", text: reply.text },
    },
    { type: "content_block_stop", index: 0 },
    {
      type: "message_delta",
      delta: { stop_reason: isTool ? "tool_use" : "end_turn", stop_sequence: null },
      usage: { output_tokens: 5 },
    },
    { type: "message_stop" },
  ];
};

const codexEvents = (id: string, reply: Reply) => [
  { type: "response.created", response: { id } },
  {
    type: "response.output_item.done",
    output_index: 0,
    item:
      "toolCall" in reply
        ? {
            type: "function_call",
            id: `fc_${id}`,
            call_id: reply.toolCall,
            name: "update_plan",
            arguments: '{"plan":[{"step":"Wait","status":"in_progress"}]}',
          }
        : {
            type: "message",
            id: `msg_${id}`,
            role: "assistant",
            content: [{ type: "output_text", text: reply.text }],
          },
  },
  {
    type: "response.completed",
    response: { id, usage: { input_tokens: 10, output_tokens: 5, total_tokens: 15 } },
  },
];

function newestPrompt(conversation: ReadonlyArray<unknown>): string | undefined {
  // Claude can add its token count as a system message behind the message that asks for something.
  const last = JSON.stringify(
    conversation.findLast((item) => !Predicate.hasProperty(item, "role") || item.role !== "system"),
  );
  if (COMPACTION_REQUEST.test(last)) return "compaction";
  if (last.includes("<task-notification>")) return "wake";
  return [...JSON.stringify(conversation).matchAll(PROMPT)].at(-1)?.[1];
}

/**
 * A local stand-in for the Anthropic Messages and OpenAI Responses APIs that the real CLIs talk to.
 *
 * It is also the CLIs' HTTP proxy: a request to another host arrives here, is refused, and is
 * listed in `violations`. A CLI that ignored the proxy variables would not be seen.
 */
export const makeProviderMockApi = Effect.acquireRelease(
  Effect.promise(async () => {
    const requests: MockModelRequest[] = [];
    const violations: string[] = [];
    const held = new Map<string, { arrived: () => void; released: Promise<void> }>();
    const failing = new Set<string>();
    const background = new Map<string, string>();
    let toolCalls = 0;

    const answer = async (request: NodeHttp.IncomingMessage, response: NodeHttp.ServerResponse) => {
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(chunk as Buffer);
      const url = request.url ?? "";
      const path = url.split("?")[0];
      if (!url.startsWith("/")) violations.push(`${request.method} ${url}`);
      const key = request.headers["x-api-key"] ?? request.headers.authorization;
      if (key !== undefined && key !== MOCK_API_KEY && key !== `Bearer ${MOCK_API_KEY}`) {
        violations.push(`A key other than the mock's was sent to ${path}`);
      }
      const isClaude = path === "/v1/messages";
      if (request.method !== "POST" || !(isClaude || path === "/v1/responses")) {
        response.writeHead(404, { "content-type": "application/json" });
        response.end('{"error":{"type":"not_found_error","message":"Not in the mock"}}');
        return;
      }
      const body: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      const field = (name: string) => (Predicate.hasProperty(body, name) ? body[name] : undefined);
      const items = field(isClaude ? "messages" : "input");
      const conversation = Array.isArray(items) ? items : [];
      const prompt = newestPrompt(conversation) ?? "unknown";
      requests.push({ prompt, conversation: JSON.stringify(conversation) });

      const hold = held.get(prompt);
      hold?.arrived();
      await hold?.released;
      if (failing.has(prompt)) {
        response.writeHead(400, { "content-type": "application/json" });
        response.end('{"error":{"type":"invalid_request_error","message":"Refused by the mock"}}');
        return;
      }
      // "work" keeps calling a tool, so its turn runs until a steer reaches the model.
      const working = prompt === "work" && ++toolCalls <= MAX_TOOL_CALLS;
      if (working) await NodeTimersPromises.setTimeout(TOOL_CALL_DELAY_MS);
      const command = background.get(prompt);
      background.delete(prompt);
      const reply: Reply = working
        ? { toolCall: `call_${toolCalls}` }
        : command !== undefined
          ? { toolCall: `background_${prompt}`, background: command }
          : {
              text:
                prompt === "compaction" ? `<summary>${MOCK_SUMMARY}</summary>` : mockAnswer(prompt),
            };
      const id = `mock_${requests.length}`;
      response.writeHead(200, { "content-type": "text/event-stream" });
      for (const event of isClaude
        ? claudeEvents(id, field("model"), reply)
        : codexEvents(id, reply)) {
        response.write(`event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`);
      }
      response.end();
    };

    const server = NodeHttp.createServer((request, response) => {
      answer(request, response).catch((cause: unknown) => {
        violations.push(`The mock failed: ${String(cause)}`);
        response.destroy();
      });
    });
    server.on("connect", (request, socket) => {
      violations.push(`CONNECT ${request.url}`);
      socket.on("error", () => {});
      socket.end("HTTP/1.1 403 Forbidden\r\n\r\n");
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    const port = address !== null && typeof address === "object" ? address.port : 0;

    return {
      url: `http://127.0.0.1:${port}`,
      server,
      requests,
      violations,
      /** Refuses every request whose newest message has this name. */
      fail: (prompt: string) => void failing.add(prompt),
      /** Claude only: the first answer to a message starts this shell command in the background. */
      runInBackground: (prompt: string, command: string) => void background.set(prompt, command),
      /** Holds the answer to a message. `arrived` ends once the CLI has asked for it. */
      hold: (prompt: string) => {
        const arrived = Promise.withResolvers<void>();
        const released = Promise.withResolvers<void>();
        held.set(prompt, { arrived: arrived.resolve, released: released.promise });
        return { arrived: Effect.promise(() => arrived.promise), release: released.resolve };
      },
    };
  }),
  ({ server }) =>
    Effect.promise(
      () =>
        new Promise<void>((resolve) => {
          server.close(() => resolve());
          server.closeAllConnections();
        }),
    ),
);
export type ProviderMockApi = Effect.Success<typeof makeProviderMockApi>;
