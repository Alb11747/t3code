import { effortHint, sendOptionProblem } from "./dispatchOptions.fork.ts";
import { expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";
import { advertisedJsonSchema } from "./advertisedJsonSchema.ts";
import { OrchestratorToolkit } from "./toolkits/orchestrator/tools.ts";
import { ProjectToolkit } from "./toolkits/project/tools.ts";
import { ThreadToolkit } from "./toolkits/thread/tools.ts";
const advertisedOptions = (
  tool: Parameters<typeof advertisedJsonSchema>[0],
  path: ReadonlyArray<string>,
) => {
  let node: unknown = advertisedJsonSchema(tool);
  for (const key of path) {
    node =
      typeof node === "object" && node !== null
        ? key === "items"
          ? (node as { items?: unknown }).items
          : (node as { properties?: Record<string, unknown> }).properties?.[key]
        : undefined;
  }
  return node;
};

it("advertises JSON null for account selections that support automatic routing", () => {
  for (const [tool, path] of [
    [ThreadToolkit.tools.t3_thread_configure, ["account"]],
    [ProjectToolkit.tools.t3_thread_launch, ["account"]],
    [OrchestratorToolkit.tools.delegate_task, ["target", "account"]],
    [OrchestratorToolkit.tools.create_threads, ["threads", "items", "target", "account"]],
    // Fork: null stops a thread reporting to its owner.
    [ThreadToolkit.tools.t3_thread_configure, ["reportTo"]],
  ] as const) {
    expect(advertisedOptions(tool, path), tool.name).toMatchObject({
      anyOf: expect.arrayContaining([
        expect.objectContaining({ type: "null" }),
        expect.objectContaining({ type: "string" }),
      ]),
    });
  }
});

it("decodes an explicit automatic account without conflating it with omission", () => {
  const decode = Schema.decodeUnknownSync(
    Schema.toCodecJson(ThreadToolkit.tools.t3_thread_configure.parametersSchema),
  );
  expect(decode({ account: null })).toEqual({ account: null });
  expect(decode({})).toEqual({});
  expect(decode({ account: "null" })).toEqual({ account: "null" });
});

it("advertises an optional instanceId where agents may name a model family", () => {
  for (const tool of [
    ProjectToolkit.tools.t3_thread_launch,
    ThreadToolkit.tools.t3_thread_configure,
  ] as const) {
    const schema = advertisedJsonSchema(tool) as {
      properties: Record<string, { properties?: Record<string, unknown>; required?: string[] }>;
    };
    const selection = schema.properties.modelSelection!;
    expect(selection.properties, tool.name).toMatchObject({
      instanceId: { type: "string" },
      model: { type: "string" },
    });
    expect(selection.required ?? [], tool.name).not.toContain("instanceId");
    expect(selection.required ?? [], tool.name).toContain("model");

    const fields: Record<string, Schema.Codec<unknown, unknown>> = tool.parametersSchema.fields;
    const decode = Schema.decodeUnknownSync(Schema.toCodecJson(fields.modelSelection!));
    expect(decode({ provider: "codex", model: "gpt-6-astra" }), tool.name).toEqual({
      instanceId: "codex",
      model: "gpt-6-astra",
    });
  }
});

it("explains passive inbox delivery and model-specific effort before dispatch", () => {
  expect(advertisedOptions(OrchestratorToolkit.tools.t3_thread_send, ["priority"])).toMatchObject({
    description: expect.stringContaining("Omit mode"),
  });
  expect(
    advertisedOptions(OrchestratorToolkit.tools.delegate_task, ["target", "options"]),
  ).toMatchObject({
    description: expect.stringContaining("reasoningEffort"),
  });
  for (const mode of ["steer", "restart"] as const) {
    expect(sendOptionProblem({ mode, priority: "fyi", deliverWithinMinutes: 5 })).toContain(
      "omit mode",
    );
  }
  for (const mode of ["auto", "queue"] as const) {
    expect(sendOptionProblem({ mode, priority: "fyi", deliverWithinMinutes: 0 })).toBeUndefined();
  }
  expect(sendOptionProblem({ priority: "fyi", deliverWithinMinutes: 5 })).toBeUndefined();
  expect(sendOptionProblem({ mode: "steer" })).toBeUndefined();
  expect(sendOptionProblem({ deliverWithinMinutes: 0 })).toContain("priority");
  expect(
    sendOptionProblem({ priority: "fyi", expireAfterMinutes: 1, deliverWithinMinutes: 1 }),
  ).toContain("expireAfterMinutes");
  const claude = { id: "effort" };
  const codex = { id: "reasoningEffort" };
  expect(effortHint("reasoning_effort", [codex])).toContain("options.reasoningEffort");
  expect(effortHint("reasoningEffort", [claude])).toContain("options.effort");
  expect(effortHint("reasoning_effort", [claude, codex])).toBe("");
  expect(effortHint("unrelated", [codex])).toBe("");
});
