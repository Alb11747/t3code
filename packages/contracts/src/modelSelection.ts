import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";

import { TrimmedNonEmptyString } from "./baseSchemas.ts";
import { ProviderOptionSelections } from "./model.ts";
import { ProviderInstanceId } from "./providerInstance.ts";

const ModelSelectionWire = Schema.Struct({
  instanceId: ProviderInstanceId,
  model: TrimmedNonEmptyString,
  options: Schema.optionalKey(ProviderOptionSelections),
});

const ModelSelectionSource = Schema.Struct({
  provider: Schema.optional(Schema.Unknown),
  instanceId: Schema.optional(Schema.Unknown),
  model: Schema.Unknown,
  // Keep decoding array or object forms; advertised MCP JSON Schema uses the object map.
  options: Schema.optional(Schema.NullOr(ProviderOptionSelections)),
});

const modelSelectionWireInput = (raw: typeof ModelSelectionSource.Type) => {
  const instanceId =
    raw.instanceId !== undefined
      ? raw.instanceId
      : typeof raw.provider === "string"
        ? raw.provider
        : undefined;
  return {
    ...(instanceId === undefined ? {} : { instanceId }),
    model: raw.model,
    ...(raw.options == null ? {} : { options: raw.options }),
  };
};

export const ModelSelection = ModelSelectionSource.pipe(
  Schema.decodeTo(
    ModelSelectionWire,
    SchemaTransformation.transformEffect({
      decode: (raw) =>
        Effect.succeed(modelSelectionWireInput(raw) as typeof ModelSelectionWire.Encoded),
      encode: (value) => Effect.succeed(value as typeof ModelSelectionSource.Type),
    }),
  ),
);
export type ModelSelection = typeof ModelSelection.Type;

// An MCP request may leave the instance implicit when it names a model family.
const McpModelSelectionWire = Schema.Struct({
  ...ModelSelectionWire.fields,
  instanceId: Schema.optionalKey(
    ProviderInstanceId.annotate({
      description:
        "Required for an exact model. Omit for a family such as claude-opus or gpt-sol to use your provider if it offers the family, otherwise the default provider for that family.",
    }),
  ),
});

export const McpModelSelection = ModelSelectionSource.pipe(
  Schema.decodeTo(
    McpModelSelectionWire,
    SchemaTransformation.transformEffect({
      decode: (raw) =>
        Effect.succeed(modelSelectionWireInput(raw) as typeof McpModelSelectionWire.Encoded),
      encode: (value) => Effect.succeed(value as typeof ModelSelectionSource.Type),
    }),
  ),
).annotate({
  description:
    "A model selection. For a family name such as claude-opus or gpt-sol, omit instanceId to use your provider if it offers the family, otherwise the default provider for that family.",
});
export type McpModelSelection = typeof McpModelSelection.Type;
