import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

const decodeDetail = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ _tag: Schema.String, detail: Schema.NonEmptyString })),
);

/** Fork: some fork tools declare failures with a `detail` and no code. Show its words, not its JSON. */
export const peerFailureText = (text: string) =>
  Option.match(decodeDetail(text), { onNone: () => text, onSome: ({ detail }) => detail });

/** Fork: MCP's bare "not found" for a tool a peer lacks reads as if the thread were missing. */
export const peerErrorMessage = (tool: string, message: string) =>
  message === `Tool '${tool}' not found`
    ? `The linked environment does not offer ${tool}. Its T3 Code is older, is a build without it, or has it turned off.`
    : message;
