import { RuntimeRequestId } from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";

// Older peers reject unrecognized tool arguments. They ignore a new header and wait as usual.
const HEADER = "t3-known-question";
const MAX_HEADER_LENGTH = 2_048;
const decode = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.NullOr(RuntimeRequestId)));

export function questionWaitHeader(
  id: RuntimeRequestId | null | undefined,
): Record<string, string> {
  if (id === undefined) return {};
  const value = encodeURIComponent(JSON.stringify(id));
  return value.length <= MAX_HEADER_LENGTH ? { [HEADER]: value } : {};
}

export function withQuestionWait(
  scope: McpInvocationScope,
  headers: Readonly<Record<string, string>>,
): McpInvocationScope {
  const value = headers[HEADER];
  if (value === undefined || value.length > MAX_HEADER_LENGTH || scope.client?.linked !== true)
    return scope;
  try {
    const decoded = decode(decodeURIComponent(value));
    return Option.isNone(decoded)
      ? scope
      : { ...scope, client: { ...scope.client, knownQuestionId: decoded.value } };
  } catch {
    return scope;
  }
}
