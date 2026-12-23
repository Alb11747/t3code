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
  provider: Schema.optional(Schema.NullOr(Schema.String)).annotateKey({ advertiseNull: true }),
  instanceId: Schema.optional(Schema.NullOr(Schema.String)).annotateKey({ advertiseNull: true }),
  model: Schema.String,
  // Keep decoding array or object forms; advertised MCP JSON Schema uses the object map.
  options: Schema.optional(Schema.NullOr(ProviderOptionSelections)),
});

const modelSelectionWireInput = (raw: typeof ModelSelectionSource.Type) => {
  const instanceId = raw.instanceId ?? raw.provider ?? undefined;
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

const McpModelSelectionDecoded = ModelSelectionSource.pipe(
  Schema.decodeTo(
    McpModelSelectionWire,
    SchemaTransformation.transformEffect({
      decode: (raw) =>
        Effect.succeed(modelSelectionWireInput(raw) as typeof McpModelSelectionWire.Encoded),
      encode: (value) => Effect.succeed(value as typeof ModelSelectionSource.Type),
    }),
  ),
);

const McpModelSelectionJsonSchema = Schema.toJsonSchemaDocument(
  Schema.Struct({
    instanceId: Schema.optionalKey(
      Schema.String.annotate({
        description:
          "Required for an exact model. Omit for a family such as claude-opus or gpt-sol to use your provider if it offers the family, otherwise the default provider for that family.",
      }),
    ),
    model: Schema.String,
    options: Schema.optional(Schema.NullOr(ProviderOptionSelections)),
  }),
).schema;

// Advertise typed fields (as upstream's OrchestratorMcpModelSelection does) while still decoding
// legacy `provider` calls and an omitted instanceId.
export const McpModelSelection = Schema.Any.check(
  Schema.makeFilter(() => true, { toJsonSchema: () => McpModelSelectionJsonSchema }),
)
  .pipe(
    Schema.decodeTo(McpModelSelectionDecoded, SchemaTransformation.passthrough({ strict: false })),
  )
  .annotate({
    description:
      "A model selection. For a family name such as claude-opus or gpt-sol, omit instanceId to use your provider if it offers the family, otherwise the default provider for that family.",
  });
export type McpModelSelection = typeof McpModelSelection.Type;
