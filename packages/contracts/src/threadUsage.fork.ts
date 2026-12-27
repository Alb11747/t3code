import * as Schema from "effect/Schema";

const Counts = Schema.Struct({
  input: Schema.Number,
  output: Schema.Number,
  cached: Schema.Number,
  written: Schema.Number,
  reasoning: Schema.Number,
  measured: Schema.Number,
  missing: Schema.Number,
  partial: Schema.Number,
  usd: Schema.Number,
  priced: Schema.Number,
  points: Schema.Number,
  calibrated: Schema.Number,
  otherInput: Schema.Number,
  otherOutput: Schema.Number,
  unknownInput: Schema.Boolean,
  unknownOutput: Schema.Boolean,
  unknownOther: Schema.Boolean,
  unknownCache: Schema.Boolean,
});
const Row = Schema.Struct({ id: Schema.String, label: Schema.String, counts: Counts });
export const ThreadUsage = Schema.Struct({
  self: Counts,
  descendants: Counts,
  total: Counts,
  models: Schema.Array(Row),
  children: Schema.Array(Row),
  childCount: Schema.Number,
  deletedWithoutReceipts: Schema.Number,
  remote: Schema.Number,
  truncated: Schema.Boolean,
});
export type ThreadUsage = typeof ThreadUsage.Type;
