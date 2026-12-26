import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { AuthMcpClientAccess } from "@t3tools/contracts/auth";
import type {
  OrchestrationV2ServerCommand,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";

import type { CapturedTurn } from "../../../testkit/CapturingCodexAdapter.ts";
import { linkTo } from "../PeerLinks.testkit.ts";
import { RESULT_IS_AWAITED } from "./DirectMove.fork.ts";
import type { ThreadHandoffFixtures } from "./ThreadHandoff.test.ts";

const CONTINUE = "DIRECT_MOVE_CONTINUE: run the e2e suite there.";
const BOX_PROJECT = ProjectId.make("project:box");
export const movedLead = { lead: true, leadOrderKey: "a0" } as const;

/** Moves an agent starts itself (rules.md#direct-move), on the two real orchestrators. */
export function runDirectMoveSuite(fixtures: ThreadHandoffFixtures) {
  const { laptop, box, git, idle, layerTestHost, makeLaptop, makeRepos, modelSelection } = fixtures;
  const { projectAt, serveBox, threadId, until } = fixtures;

  /** A laptop thread in the middle of a turn, linked to the box. */
  const midTurn = Effect.fnUntraced(function* (
    options: {
      readonly access?: AuthMcpClientAccess;
      readonly lostReplies?: number;
      readonly olderPeer?: boolean;
      readonly pausePack?: Effect.Effect<void>;
      readonly afterSettleReads?: Effect.Effect<void>;
      readonly duringChecks?: Effect.Effect<void>;
      readonly follow?: boolean;
      readonly thread?: Partial<Extract<OrchestrationV2ServerCommand, { type: "thread.create" }>>;
      readonly boxHasOtherProject?: boolean;
      readonly boxHasArchivedCopy?: boolean;
    } = {},
  ) {
    const path = yield* Path.Path;
    const fileSystem = yield* FileSystem.FileSystem;
    const { root, laptopRepo, boxRepo, forgeUrl } = yield* makeRepos;
    const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    const archivedCopy = path.join(root, "archived-copy");
    if (options.boxHasArchivedCopy === true) {
      yield* git(root, ["clone", "--quiet", path.join(root, "origin.git"), archivedCopy]);
      yield* git(archivedCopy, ["remote", "set-url", "origin", forgeUrl]);
    }
    const other = path.join(root, "other");
    if (options.boxHasOtherProject === true) {
      yield* git(root, ["clone", "--quiet", path.join(root, "origin.git"), other]);
      yield* git(other, ["remote", "set-url", "origin", "https://github.com/acme/other.git"]);
    }
    const b = yield* serveBox(boxRepo, path.join(root, "box-state"), turns, [
      projectAt("project:box", boxRepo),
      ...(options.boxHasOtherProject === true ? [projectAt("project:other", other)] : []),
      ...(options.boxHasArchivedCopy === true
        ? [
            {
              ...projectAt("project:archived-copy", archivedCopy),
              archivedAt: "2026-11-13T23:55:35.000Z",
            },
          ]
        : []),
    ]);
    const releases = yield* Queue.unbounded<void>();
    const a = yield* makeLaptop(
      laptopRepo,
      turns,
      Queue.take(releases),
      options.lostReplies === undefined ? undefined : yield* Ref.make(options.lostReplies),
      options.pausePack,
      undefined,
      undefined,
      options.afterSettleReads,
      options.duringChecks,
      options.olderPeer,
    );
    yield* linkTo(a.links, b, options.access ?? "full-access");
    if (options.follow !== false) yield* a.handoff.start_();
    const create = (id: ThreadId, more: typeof options.thread = {}) =>
      a.orchestrator.dispatch({
        type: "thread.create",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make(`command:create:${id}`),
        threadId: id,
        projectId: ProjectId.make("project:laptop"),
        title: "Flaky login test",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: laptopRepo,
        ...more,
      });
    const owner = ThreadId.make("thread:owner");
    yield* create(owner);
    yield* create(threadId, options.thread);
    const send = (
      id: string,
      more: Partial<Extract<OrchestrationV2ServerCommand, { type: "message.dispatch" }>> = {},
    ) =>
      a.orchestrator.dispatch({
        type: "message.dispatch",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make(`command:send:${id}`),
        threadId,
        messageId: MessageId.make(`message:${id}`),
        text: "Move this to the box.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        ...more,
      });
    yield* send("ask");
    const running = yield* until(a.orchestrator, threadId, ({ providerTurns }) =>
      providerTurns.some((turn) => turn.status === "running"),
    );
    return {
      a,
      b,
      turns,
      create,
      send,
      runId: running.runs[0]!.id,
      ask: (input: { environmentId?: EnvironmentId | undefined; projectId?: ProjectId } = {}) =>
        a.handoff.propose(
          {
            environmentId: laptop.environmentId,
            requestNamespace: "test",
            thread: {
              threadId,
              providerSessionId: "session",
              providerInstanceId: modelSelection.instanceId,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 0,
          },
          { environmentId: box.environmentId, continuationPrompt: CONTINUE, ...input },
        ),
      /** The files uploaded to the box. */
      received: fileSystem.readDirectory(path.join(root, "box-state", "userdata", "attachments")),
      endTurn: Queue.offer(releases, undefined),
      here: a.orchestrator.getThreadProjection(threadId),
      reaches: (state: string) =>
        until(a.orchestrator, threadId, ({ thread }) => thread.handoff?.state === state),
    };
  });

  const cards = (projection: OrchestrationV2ThreadProjection) =>
    projection.turnItems.filter((item) => item.type === "handoff_request");
  const wakes = (projection: OrchestrationV2ThreadProjection) =>
    projection.messages.filter((message) => message.notification?.outcome === "failed");
  const arrivals = (turns: ReadonlyArray<CapturedTurn>) =>
    turns.filter((turn) => turn.text.includes("DIRECT_MOVE_CONTINUE"));

  it.live.each([
    { name: "at the end of its turn", lostReplies: 0, follow: true },
    { name: "once despite a lost import reply", lostReplies: 1, follow: true },
    { name: "when only the startup sweep sees its ended turn", lostReplies: 0, follow: false },
    // A PC thread kept its card on Dec 26, 2026: Lazarus had archived projects of the same repository.
    { name: "despite an archived copy", lostReplies: 0, follow: true, boxHasArchivedCopy: true },
  ])("an agent's move needs no card and leaves $name", ({ name: _, ...options }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { follow } = options;
        const t = yield* midTurn(options);
        const answers = yield* Effect.all([t.ask(), t.ask()], { concurrency: "unbounded" });
        expect([...answers, yield* t.ask()].map(({ state }) => state)).toEqual([
          "queued",
          "queued",
          "queued",
        ]);
        expect(
          yield* Effect.flip(t.ask({ environmentId: EnvironmentId.make("environment-else") })),
        ).toMatchObject({ reason: "refused" });
        const waiting = yield* t.here;
        expect(waiting.thread.handoff?.state).toBe("pending");
        expect(cards(waiting)).toMatchObject([{ handoffStatus: "accepted", direct: true }]);

        yield* t.endTurn;
        if (!follow) {
          yield* idle(t.a.orchestrator, threadId);
          expect((yield* t.here).thread.handoff?.state).toBe("pending");
          yield* t.a.handoff.start_();
        }
        const { thread } = yield* t.reaches("departed");
        if (thread.handoff?.state !== "departed") return yield* Effect.die("not departed");
        yield* idle(t.b.orchestrator, thread.handoff.threadId);
        expect(arrivals(yield* Ref.get(t.turns))).toHaveLength(1);
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  it.live.each([
    { funding: "plan-only", expected: "plan-only" },
    { funding: "allow-credits", expected: undefined },
    { funding: undefined, expected: undefined },
  ] as const)("a move carries only a restriction ($funding)", ({ funding, expected }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const t = yield* midTurn({
          lostReplies: 1,
          olderPeer: expected === undefined,
          thread: funding === undefined ? {} : { codexFunding: funding },
        });
        yield* t.ask();
        yield* t.endTurn;
        const { thread } = yield* t.reaches("departed");
        if (thread.handoff?.state !== "departed") return yield* Effect.die("not departed");
        const moved = yield* idle(t.b.orchestrator, thread.handoff.threadId);
        expect(moved.thread.codexFunding).toBe(expected);
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  it.live("an older peer cannot take a plan-only thread, even with the legacy flag", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const t = yield* midTurn({
          lostReplies: 0,
          olderPeer: true,
          thread: { planUsageOnly: true },
        });
        expect((yield* Effect.flip(t.ask())).message).toBe(
          "This thread may only use plan quota on Codex, and T3 Code on that machine is too old to keep that limit. Update it there, then move the thread.",
        );
        const here = yield* t.here;
        expect(here.thread.handoff).toBeUndefined();
        expect(cards(here)).toHaveLength(0);
        yield* t.endTurn;
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  const owner = ThreadId.make("thread:owner");
  it.live.each<{
    name: string;
    setup?: Parameters<typeof midTurn>[0];
    input?: { projectId: ProjectId };
    reporter?: true;
  }>([
    { name: "a supervised thread", setup: { thread: { runtimeMode: "approval-required" } } },
    { name: "a thread in plan mode", setup: { thread: { interactionMode: "plan" } } },
    { name: "a link below full access", setup: { access: "auto" } },
    {
      name: "a thread that reports to an owner",
      setup: { thread: { reportTo: { threadId: owner } } },
    },
    { name: "a thread others report to", reporter: true },
    {
      name: "a named project with another repository",
      setup: { boxHasOtherProject: true },
      input: { projectId: ProjectId.make("project:other") },
    },
  ])("$name still asks with a card and moves nothing", ({ setup, input, reporter }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const t = yield* midTurn(setup);
        if (reporter) {
          yield* t.create(ThreadId.make("thread:reporter"), { reportTo: { threadId } });
        }
        expect((yield* t.ask(input)).state).toBe("proposed");
        yield* t.endTurn;
        yield* idle(t.a.orchestrator, threadId);
        const after = yield* t.here;
        expect(after.thread.handoff).toBeUndefined();
        expect(cards(after)).toMatchObject([{ handoffStatus: "pending" }]);
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  it.live.each<{
    name: string;
    thread: NonNullable<NonNullable<Parameters<typeof midTurn>[0]>["thread"]>;
  }>([
    {
      name: "a workflow step",
      thread: {
        workflowRun: {
          environmentId: laptop.environmentId,
          runId: "run",
          workflow: "release",
          step: "check",
        },
      },
    },
    {
      name: "a delegated thread",
      thread: {
        linkOrigin: { sessionId: "session:box", label: box.label, access: "full-access" },
        delegatedFrom: { environmentId: box.environmentId, threadId: owner, title: "Owner" },
      },
    },
  ])("the agent of $name cannot move it away from what awaits it", ({ thread }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const t = yield* midTurn({ thread });
        expect(yield* Effect.flip(t.ask())).toMatchObject({
          reason: "refused",
          message: RESULT_IS_AWAITED,
        });
        expect(cards(yield* t.here)).toEqual([]);
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  it.live("an older card accepted while a request is checked wins", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const accept = yield* Ref.make<Effect.Effect<void>>(Effect.void);
        const t = yield* midTurn({
          duringChecks: Ref.getAndSet(accept, Effect.void).pipe(Effect.flatten),
        });
        expect((yield* t.ask({ environmentId: undefined })).state).toBe("proposed");
        const card = cards(yield* t.here)[0]!;
        yield* Ref.set(
          accept,
          t.a.handoff
            .start({ threadId, environmentId: box.environmentId, turnItemId: card.id })
            .pipe(Effect.orDie, Effect.asVoid),
        );
        expect(yield* Effect.flip(t.ask())).toMatchObject({ reason: "refused" });
        const after = yield* t.here;
        expect(after.thread.handoff?.state).toBe("pending");
        expect(after.thread.handoff).not.toHaveProperty("requestedByRunId");
        expect(cards(after)).toHaveLength(1);
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  it.live("a move the user cancelled needs a card when the same turn asks again", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const t = yield* midTurn();
        expect((yield* t.ask()).state).toBe("queued");
        yield* t.a.handoff.cancel({ threadId });
        expect((yield* t.ask()).state).toBe("proposed");
        yield* t.endTurn;
        yield* idle(t.a.orchestrator, threadId);
        expect((yield* t.here).thread.handoff).toBeUndefined();
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  type MidTurn = Effect.Success<ReturnType<typeof midTurn>>;
  const must = <A, E>(effect: Effect.Effect<A, E>) => effect.pipe(Effect.orDie, Effect.asVoid);
  const inboxItem = (t: Pick<MidTurn, "send">) =>
    must(
      t.send("fyi", {
        createdBy: "agent",
        creationSource: "mcp",
        inboxOnly: true,
        dispatchMode: { type: "queue_after_active" },
      }),
    );
  const superviseThread = (t: Pick<MidTurn, "a">) =>
    must(
      t.a.orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("command:lower"),
        threadId,
        runtimeMode: "approval-required",
      }),
    );
  /** What Stop records on a run whose provider still finishes it as completed. */
  const stopMarker = (t: MidTurn) =>
    must(
      Effect.gen(function* () {
        const run = (yield* t.here).runs[0]!;
        const at = yield* DateTime.now;
        yield* t.a.sink.write({
          events: [
            {
              type: "turn-item.updated",
              threadId,
              runId: run.id,
              id: EventId.make("event:late-stop"),
              occurredAt: at,
              payload: {
                id: TurnItemId.make("turn-item:late-stop"),
                threadId,
                runId: run.id,
                nodeId: run.rootNodeId,
                providerThreadId: run.providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1_000,
                status: "completed",
                title: "Interrupt requested",
                startedAt: at,
                completedAt: at,
                updatedAt: at,
                type: "run_interrupt_request",
                message: "Stopped by user.",
              },
            },
          ],
        });
      }),
    );
  it.live.each<{
    name: string;
    act: (t: MidTurn) => Effect.Effect<void>;
    woken: boolean;
  }>([
    {
      name: "Stop",
      act: (t) =>
        must(
          t.a.orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("command:stop"),
            threadId,
            runId: t.runId,
          }),
        ),
      woken: false,
    },
    {
      name: "Stop as the turn finishes",
      act: (t) => stopMarker(t).pipe(Effect.andThen(t.endTurn), Effect.asVoid),
      woken: false,
    },
    {
      name: "a new message",
      act: (t) =>
        must(t.send("stay", { dispatchMode: { type: "steer_active", targetRunId: t.runId } })).pipe(
          Effect.andThen(t.endTurn),
          Effect.asVoid,
        ),
      woken: false,
    },
    {
      name: "an unread inbox item",
      act: (t) => inboxItem(t).pipe(Effect.andThen(t.endTurn), Effect.asVoid),
      woken: true,
    },
    {
      name: "a lowered thread mode",
      act: (t) => superviseThread(t).pipe(Effect.andThen(t.endTurn), Effect.asVoid),
      woken: true,
    },
  ])("$name before the turn ends keeps a queued move here", ({ act, woken }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const t = yield* midTurn({ follow: woken });
        expect((yield* t.ask()).state).toBe("queued");
        yield* act(t);
        if (!woken) {
          // Settled here rather than by the follower, so a wrong wake is sent before the check.
          yield* idle(t.a.orchestrator, threadId);
          yield* t.a.handoff.settle(threadId);
        }
        const failed = yield* t.reaches("failed");
        expect(cards(failed)).toMatchObject([
          { handoffStatus: "accepted", direct: true, failure: expect.any(String) },
        ]);
        if (woken) {
          const told = yield* until(t.a.orchestrator, threadId, (p) => wakes(p).length > 0);
          expect(wakes(told)[0]?.text).not.toContain("The user accepted");
          yield* until(t.a.orchestrator, threadId, (p) =>
            p.runs.some((run) => run.status === "running"),
          );
          expect((yield* t.ask()).state).toBe("proposed");
          yield* t.endTurn;
          // The capturing provider never reads the inbox, so its item stays queued.
          yield* until(t.a.orchestrator, threadId, (p) =>
            p.runs.every((run) => run.status === "completed" || run.inboxOnly === true),
          );
        }
        expect(wakes(yield* t.here)).toHaveLength(woken ? 1 : 0);
        expect(arrivals(yield* Ref.get(t.turns))).toEqual([]);
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  it.live("an inbox item that lands while a queued move settles does not strand it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const land = yield* Ref.make<Effect.Effect<void>>(Effect.void);
        const armed = yield* Ref.make(false);
        const t = yield* midTurn({
          follow: false,
          afterSettleReads: Ref.getAndSet(armed, false).pipe(
            Effect.flatMap((now) => (now ? Ref.get(land).pipe(Effect.flatten) : Effect.void)),
          ),
        });
        yield* Ref.set(land, inboxItem(t));
        yield* t.ask();
        yield* t.endTurn;
        yield* idle(t.a.orchestrator, threadId);
        yield* Ref.set(armed, true);
        yield* t.a.handoff.settle(threadId);
        expect((yield* t.here).thread.handoff?.state).toBe("failed");
      }),
    ).pipe(Effect.provide(layerTestHost)),
  );

  it.live.each<{ name: string; lower: (t: MidTurn) => Effect.Effect<void> }>([
    {
      name: "thread",
      lower: superviseThread,
    },
    {
      name: "link",
      lower: (t) =>
        must(
          t.a.links
            .unlink(box.environmentId)
            .pipe(Effect.andThen(linkTo(t.a.links, t.b, "approval-required"))),
        ),
    },
  ])(
    "access lowered on the $name while packing stops a direct move before it is sent",
    ({ lower }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const packing = yield* Deferred.make<void>();
          const resume = yield* Deferred.make<void>();
          const t = yield* midTurn({
            pausePack: Deferred.succeed(packing, undefined).pipe(
              Effect.andThen(Deferred.await(resume)),
            ),
          });
          yield* t.ask({ projectId: BOX_PROJECT });
          yield* t.endTurn;
          yield* Deferred.await(packing);
          yield* lower(t);
          yield* Deferred.succeed(resume, undefined);
          yield* t.reaches("failed");
          expect(yield* t.received).toEqual([]);
          expect(arrivals(yield* Ref.get(t.turns))).toEqual([]);
        }),
      ).pipe(Effect.provide(layerTestHost)),
  );
}
