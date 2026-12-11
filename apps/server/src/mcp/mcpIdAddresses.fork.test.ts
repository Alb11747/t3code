import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  OrchestratorMcpFailure,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationProjectShell,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { ProjectService } from "../project/ProjectService.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import {
  resolveEnvironmentAddress,
  resolveIdAddresses,
  withNearMissHints,
} from "./mcpIdAddresses.fork.ts";

const callerThread = ThreadId.make("thread:caller");
const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("2b4c6d8e-0000-4000-8000-000000000001"),
  requestNamespace: "provider:caller",
  thread: {
    threadId: callerThread,
    providerSessionId: "provider:caller",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 0,
};

const box = EnvironmentId.make("9f8e7d6c-1111-4111-8111-111111111111");
const peers = Layer.mock(PeerLinks.PeerLinks)({
  names: Effect.succeed([
    { environmentId: box, label: "Box" },
    { environmentId: EnvironmentId.make("9f8e7d6c-2222-4222-8222-222222222222"), label: "Vps" },
  ]),
});

const project = (id: string, title: string) =>
  ({ id: ProjectId.make(id), title }) as OrchestrationProjectShell;
const shells = [
  project("mcp:4f1c2a9e-7b3d-4c21-9a55-0d1e2f3a4b5c", "T3 Code"),
  project("abcdef12-1111-4111-8111-111111111111", "Alpha"),
  project("abcdef12-2222-4222-8222-222222222222", "Beta"),
];
const projects = Layer.mock(ProjectService)({
  getShell: (id) => Effect.succeed(Option.fromNullishOr(shells.find((shell) => shell.id === id))),
  listShells: () => Effect.succeed(shells),
});

const run = <A, E>(
  effect: Effect.Effect<
    A,
    E,
    McpInvocationContext.McpInvocationContext | PeerLinks.PeerLinks | ProjectService
  >,
) =>
  effect.pipe(
    Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
    Effect.provide(Layer.mergeAll(peers, projects)),
  );

it.effect("resolves an environment by short ID or label, and hints at a near miss", () =>
  run(
    Effect.gen(function* () {
      expect(
        yield* resolveEnvironmentAddress(EnvironmentId.make("9f8e7d6c-11"), { hint: true }),
      ).toBe(box);
      expect(yield* resolveEnvironmentAddress(EnvironmentId.make("box"), { hint: true })).toBe(box);
      const ambiguous = yield* Effect.flip(
        resolveEnvironmentAddress(EnvironmentId.make("9f8e7d6c"), { hint: true }),
      );
      expect(ambiguous.message).toContain("matches more than one environment");
      const typo = EnvironmentId.make(box.replace("1111-4111", "1111-4112"));
      const nearMiss = yield* Effect.flip(resolveEnvironmentAddress(typo, { hint: true }));
      expect(nearMiss.message).toContain(`Did you mean \`${box}\` (Box)?`);
      expect(yield* resolveEnvironmentAddress(typo, { hint: false })).toBe(typo);
    }),
  ),
);

it.effect("resolves short project IDs, lists ambiguous ones and hints after a failed lookup", () =>
  run(
    Effect.gen(function* () {
      const resolved = yield* resolveIdAddresses("t3_project_read", { projectId: "4F1C2A9E" });
      expect(resolved.projectId).toBe(shells[0]!.id);
      const ambiguous = yield* Effect.flip(
        resolveIdAddresses("t3_project_read", { projectId: "abcdef12" }),
      );
      expect(ambiguous.message).toContain('`abcdef12-1111-4111-8111-111111111111` ("Alpha")');
      expect(ambiguous.message).toContain('`abcdef12-2222-4222-8222-222222222222` ("Beta")');
      const typo = shells[0]!.id.replace("7b3d", "7b3e");
      expect((yield* resolveIdAddresses("t3_project_read", { projectId: typo })).projectId).toBe(
        typo,
      );
      const notFound = new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "The project was not found.",
      });
      const failed = yield* Effect.flip(
        withNearMissHints("t3_project_read", { projectId: typo }, notFound),
      );
      expect(failed.message).toBe(
        `The project was not found. Did you mean \`${shells[0]!.id}\` ("T3 Code")?`,
      );
      // A listing filter keeps its old answer.
      expect(
        yield* Effect.flip(withNearMissHints("t3_thread_search", { projectId: typo }, notFound)),
      ).toBe(notFound);
    }),
  ),
);

it.effect("leaves a remote delegate's project to the peer", () =>
  run(
    resolveIdAddresses("delegate_task", {
      target: { environmentId: "box", projectId: "4f1c2a9e" },
    }).pipe(
      Effect.map((params) =>
        expect(params.target).toEqual({ environmentId: box, projectId: "4f1c2a9e" }),
      ),
    ),
  ),
);

it.effect("resolves a run's ordinal within the tool's thread or the caller's", () =>
  run(
    Effect.gen(function* () {
      const target = ThreadId.make("thread:delegated-task:a b");
      expect(
        (yield* resolveIdAddresses("t3_thread_wait", { threadId: target, runId: "7" })).runId,
      ).toBe("run:thread:thread%3Adelegated-task%3Aa%20b:ordinal:7");
      expect(
        yield* resolveIdAddresses("t3_queue", { queuedRunId: "ordinal:3", beforeRunId: "x" }),
      ).toEqual({ queuedRunId: "run:thread:thread%3Acaller:ordinal:3", beforeRunId: "x" });
      expect((yield* resolveIdAddresses("t3_workflow", { runId: "7" })).runId).toBe("7");
    }),
  ),
);

it.effect("names a near-miss thread, archived included, only after thread_not_found", () => {
  const archived = ThreadId.make("mcp:5df7ed4e-96aa-4bbb-8ccc-0123456789ab");
  const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
    findThreadIdentity: (id) => Effect.succeed(id === archived ? { deletedAt: null } : null),
    listThreadIdHints: () =>
      Effect.succeed([
        { threadId: archived, title: "Old work", archived: true },
        { threadId: callerThread, title: "Caller", archived: false },
      ]),
  });
  const notFound = new OrchestratorMcpFailure({
    code: "thread_not_found",
    message: "The thread was not found.",
  });
  const typo = archived.replace("96aa", "96ab");
  return Effect.gen(function* () {
    const hinted = yield* Effect.flip(
      withNearMissHints("t3_thread_read", { threadId: typo }, notFound),
    );
    expect(hinted.message).toBe(
      `The thread was not found. Did you mean \`${archived}\` ("Old work", archived)?`,
    );
    const other = new OrchestratorMcpFailure({ code: "invalid_request", message: "no" });
    expect(yield* Effect.flip(withNearMissHints("t3_thread_read", { threadId: typo }, other))).toBe(
      other,
    );
    expect(
      yield* Effect.flip(withNearMissHints("t3_thread_read", { threadId: "unrelated" }, notFound)),
    ).toBe(notFound);
  }).pipe(Effect.provide(threads));
});
