import { useImperativeHandle } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import {
  EnvironmentId,
  ProviderThreadId,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import { act, render } from "../../../test/render";
import { makeThreadFixture } from "../../test-fixtures";
import {
  composerTargetKey,
  readComposerDraftPrompt,
  useComposerDraftStore,
} from "../../composerDraftStore";
import type { ChatComposerHandle } from "./ChatComposer";
import {
  addPreparingComposerImages,
  removePreparingComposerImages,
} from "./preparingComposerImages";
import { useComposerSend } from "./useComposerSend";

const mocks = await vi.hoisted(async () => {
  const { Atom } = await import("effect/reactivity");
  return {
    activeProviderThreadId: "claude-conversation",
    destinationProviderThreadId: "claude-conversation",
    contextUpdatedAt: "2026-10-26T17:00:00.000Z",
    contextTokens: 250_000,
    usageUpdatedAt: null as string | null,
    startTurn: vi.fn(),
    refreshUploads: vi.fn(),
    confirmAccount: vi.fn(),
    config: Atom.make(new Map()).pipe(Atom.keepAlive),
    presentations: Atom.make(new Map()).pipe(Atom.keepAlive),
  };
});

vi.mock("../../state/use-orchestration-command", () => ({
  useOrchestrationCommand: () => mocks.startTurn,
}));
vi.mock("../../hooks/useHandleNewThread", () => ({
  readPendingWorkspaceDefault: () => null,
  useNewThreadHandler: () => vi.fn(),
}));
vi.mock("../../hooks/useSettings", async (original) => ({
  ...(await original<typeof import("../../hooks/useSettings")>()),
  useClientSettingsHydrated: () => true,
  useEnvironmentSettings: () => true,
}));
vi.mock(import("../../state/session"), async (original) => ({
  ...(await original()),
  readEnvironmentScope: () => true,
}));
vi.mock("./useMultipleModelSend", () => ({ useMultipleModelSend: () => vi.fn() }));
vi.mock("./threadAccountSendGuard.fork", () => ({ confirmAccountForSend: mocks.confirmAccount }));
vi.mock("../../state/server", async (original) => ({
  ...(await original<typeof import("../../state/server")>()),
  environmentServerConfigsAtom: mocks.config,
}));
vi.mock("../../state/presentation", async (original) => ({
  ...(await original<typeof import("../../state/presentation")>()),
  environmentPresentations: {
    presentationsAtom: mocks.presentations,
    serverConfigsAtom: mocks.config,
  },
}));
vi.mock("../../state/threads", async (original) => {
  const { Atom } = await import("effect/reactivity");
  const DateTime = await import("effect/DateTime");
  return {
    ...(await original<typeof import("../../state/threads")>()),
    threadEnvironment: { startTurn: {}, uploadFeedback: {} },
    environmentThreadDetails: {
      quietThreadAtom: () =>
        Atom.make({
          projection: {
            thread: { activeProviderThreadId: mocks.activeProviderThreadId },
            providerTurns:
              mocks.usageUpdatedAt === null
                ? []
                : [
                    {
                      providerThreadId: mocks.destinationProviderThreadId,
                      tokenUsage: { usedTokens: 250_000, updatedAt: mocks.usageUpdatedAt },
                    },
                  ],
            providerThreads: [
              {
                id: mocks.destinationProviderThreadId,
                driver: "claudeAgent",
                providerInstanceId: "claudeAgent",
                appThreadId: "thread-test",
                ownerNodeId: null,
                updatedAt: DateTime.makeUnsafe(mocks.contextUpdatedAt),
                contextUsage: { usedTokens: mocks.contextTokens },
              },
            ],
          },
        }),
    },
  };
});
vi.mock("../../lib/attachmentUploadQueue", () => ({
  refreshExpiredAttachmentUploads: () => mocks.refreshUploads(),
  readAttachmentUpload: () => undefined,
  startAttachmentUpload: () => {},
  retryAttachmentUpload: () => {},
  releaseDraftAttachments: () => {},
  getUploadedAttachments: () => [
    {
      type: "image",
      id: "uploaded-image",
      name: "image.png",
      mimeType: "image/png",
      sizeBytes: 4,
    },
  ],
}));

import { appAtomRegistry } from "../../rpc/atomRegistry";

type SendInput = Parameters<typeof useComposerSend>[0];
type Sender = ReturnType<typeof useComposerSend>;

function Harness({ input, sender }: { input: SendInput; sender: { current: Sender | null } }) {
  const result = useComposerSend(input);
  useImperativeHandle(sender, () => result);
  return null;
}

function setup(
  provider = ProviderDriverKind.make("claudeAgent"),
  prompt = "Keep the attachment",
  currentProvider = "claudeAgent",
) {
  mocks.activeProviderThreadId =
    currentProvider === "codex" ? "codex-conversation" : "claude-conversation";
  mocks.destinationProviderThreadId = "claude-conversation";
  mocks.contextUpdatedAt = "2026-10-26T17:00:00.000Z";
  mocks.contextTokens = 250_000;
  mocks.usageUpdatedAt = null;
  mocks.startTurn.mockReset().mockResolvedValue({ _tag: "Success", value: undefined });
  mocks.refreshUploads.mockReset().mockResolvedValue(undefined);
  mocks.confirmAccount.mockReset().mockResolvedValue(true);
  const environmentId = EnvironmentId.make("compaction-send-test");
  const instanceId = ProviderInstanceId.make(provider);
  const sourceInstanceId = ProviderInstanceId.make("claudeAgent");
  const thread = makeThreadFixture({
    environmentId,
    activeProviderThreadId: ProviderThreadId.make(
      currentProvider === "codex" ? "codex-conversation" : "claude-conversation",
    ),
    modelSelection: {
      instanceId: ProviderInstanceId.make(currentProvider),
      model: currentProvider === "codex" ? "gpt-6.1-sol" : "claude-opus-4-6",
    },
  });
  const target = scopeThreadRef(environmentId, thread.id);
  const key = scopedThreadKey(target);
  const currentRouteThreadKeyRef = { current: key };
  const image = {
    type: "image" as const,
    id: "local-image",
    name: "image.png",
    mimeType: "image/png",
    sizeBytes: 4,
    file: new File(["test"], "image.png", { type: "image/png" }),
    previewUrl: "data:image/png;base64,dGVzdA==",
  };
  const config = { environment: { capabilities: { attachmentUploads: true, compactFirst: true } } };
  appAtomRegistry.set(mocks.config, new Map([[environmentId, config]]));
  appAtomRegistry.set(mocks.presentations, new Map([[environmentId, { serverConfig: config }]]));
  const handle: Partial<ChatComposerHandle> = {
    getSendContext: () => ({
      answeringPendingUserInput: false,
      prompt,
      images: [image],
      files: [],
      terminalContexts: [],
      previewAnnotations: [],
      reviewComments: [],
      threadContexts: [],
      environmentContexts: [],
      selectedPromptEffort: null,
      selectedModelOptionsForDispatch: undefined,
      selectedModelSelection: {
        instanceId,
        model: provider === "codex" ? "gpt-6.1-sol" : "claude-opus-4-6",
      },
      multipleModelSelections: null,
      providerAvailable: true,
      selectedProvider: provider,
      selectedModel: provider === "codex" ? "gpt-6.1-sol" : "claude-opus-4-6",
      selectedProviderModels: [],
      interactionMode: "default",
      interactionModeEnabled: true,
      shownPendingApprovalIds: [],
    }),
    hasPendingAttachments: () => false,
    validateProviderInput: () => true,
    resetCursorState: () => {},
    getAttachmentTargetKey: () => composerTargetKey(target),
  };
  const input: SendInput = {
    openThreadUsage: vi.fn(),
    onForkLatest: undefined,
    environmentId,
    routeThreadKey: key,
    currentRouteThreadKeyRef,
    optimisticBlobPreviews: { track: vi.fn(), release: vi.fn() },
    draftId: null,
    draftThread: null,
    activeThread: thread,
    activeThreadKey: key,
    activeThreadBranch: "main",
    activeProject: {
      id: thread.projectId,
      environmentId,
      title: "test",
      workspaceRoot: "/workspace/test",
      defaultModelSelection: null,
      scripts: [],
      createdAt: thread.createdAt,
      updatedAt: thread.updatedAt,
    },
    activeProjectDefaultModelSelection: null,
    activeMessageCount: 2,
    isServerThread: true,
    isLocalDraftThread: false,
    sideChatDisabledReason: null,
    isGitRepo: false,
    knownIsGitRepo: false,
    phase: "ready",
    activeRunRef: { runs: [], activeRunId: null, canSteer: true },
    runtimeMode: "full-access",
    sendEnvMode: "local",
    worktreeRepositories: undefined,
    startFromOrigin: false,
    localCheckoutBranchMismatch: null,
    logicalProjectEnvironments: [],
    providerInstanceEntries: [],
    composerRef: { current: handle as ChatComposerHandle },
    composerDraftTarget: target,
    promptRef: { current: prompt },
    composerImagesRef: { current: [image] },
    composerFilesRef: { current: [] },
    composerTerminalContextsRef: { current: [] },
    feedbackUploadsInFlightRef: { current: new Set<string>() },
    queuedRunEdit: {
      isEditing: false,
      editingRunId: null,
      isSaving: false,
      draftTarget: target,
      editingAttachments: null,
      removedEditingAttachments: [],
      beginEdit: vi.fn(),
      cancelEdit: vi.fn(),
      canMoveEditToStash: false,
      removeEditedRun: vi.fn(),
      removeEditingAttachment: vi.fn(),
      restoreEditingAttachment: vi.fn(),
      saveEdit: vi.fn(),
    },
    isRevertingCheckpoint: false,
    threadDetailLoading: false,
    activeEnvironmentUnavailable: false,
    isSendBusy: false,
    sendQueuesBehindSetup: false,
    isDraftHeroState: false,
    panelAnimationsActive: false,
    panelAnimationDurationMs: 0,
    keepFullHistory: false,
    compactAndSendAvailable: false,
    freshSessionAvailable: false,
    resumeCompaction: {
      usedTokens: 250_000,
      providerInstanceId: sourceInstanceId,
      providerThreadId: ProviderThreadId.make("claude-conversation"),
      sourceUpdatedAt: Date.parse("2026-10-26T17:00:00.000Z"),
    },
    usageLimitsKey: null,
    usageLimitsOffered: false,
    openUsageLimits: vi.fn(),
    clearUsageLimitsFor: vi.fn(),
    needsLoadBalancing: false,
    loadBalancing: {
      refresh: vi.fn(),
      refreshSelection: vi.fn(async () => null),
      pending: false,
      environmentId: null,
      failed: false,
    },
    refreshBeforeSend: vi.fn(async () => true),
    linkCheckoutPullRequest: vi.fn(),
    readPendingEnvironmentChange: () => null,
    pendingApprovals: [],
    respondingRequestIds: [],
    activePendingUserInput: null,
    activeProjectIsScratch: false,
    onAdvanceActivePendingUserInput: vi.fn(),
    onRespondToApproval: vi.fn(),
    beginLocalDispatch: vi.fn(),
    resetLocalDispatch: vi.fn(),
    beginWorktreeSetup: vi.fn(),
    captureDraftHeroComposerRect: vi.fn(),
    setDockedDraftHeroThreadKey: vi.fn(),
    setSetupQueueSendThreadKey: vi.fn(),
    setOptimisticUserMessages: vi.fn(),
    setFeedbackSubmissionsByThreadKey: vi.fn(),
    setThreadError: vi.fn(),
    setKeepFullHistory: vi.fn(),
    anchorNewTurn: vi.fn(),
    acknowledgeActiveThreadWoke: vi.fn(),
    handleNewThreadInActiveProject: vi.fn(),
    persistThreadSettingsForNextTurn: vi
      .fn()
      .mockResolvedValue({ _tag: "Success", value: undefined }),
  };
  return {
    input,
    currentRouteThreadKeyRef,
    sender: { current: null } as { current: Sender | null },
  };
}

it.each(["original", "destination"] as const)(
  "checks preparing attachments in the %s draft after navigating during account confirmation",
  async (owner) => {
    const { input, currentRouteThreadKeyRef, sender } = setup();
    const checking = Promise.withResolvers<void>();
    const confirmation = Promise.withResolvers<boolean>();
    mocks.confirmAccount.mockImplementationOnce(() => {
      checking.resolve();
      return confirmation.promise;
    });
    await using _screen = await render(<Harness input={input} sender={sender} />);

    const send = sender.current!.onSend();
    await checking.promise;
    const destinationKey = scopedThreadKey(
      scopeThreadRef(input.environmentId, ThreadId.make("attachment-destination")),
    );
    const targetKey =
      owner === "original" ? composerTargetKey(input.composerDraftTarget) : destinationKey;
    const image = {
      id: "pending-paste",
      name: "pasted.png",
      file: new File(["image"], "pasted.png"),
      hidden: false,
    };
    addPreparingComposerImages(targetKey, [image]);
    using _image = {
      [Symbol.dispose]: () => removePreparingComposerImages(targetKey, new Set([image.id])),
    };
    currentRouteThreadKeyRef.current = destinationKey;
    await act(async () => {
      confirmation.resolve(true);
      await send;
    });
    expect(mocks.startTurn).toHaveBeenCalledTimes(owner === "original" ? 0 : 1);
  },
);

// Fork: Steer and Auto skipped the account check whenever a turn ran, though a send to
// another instance starts a new turn there, after the running one.
describe("steering while a turn runs", () => {
  it.each([
    ["the running instance", "claudeAgent", "steer", true, false, "steer"],
    // A held or unsteerable turn (Stop requested, compaction) may run the send as its own turn.
    ["the running instance that cannot steer", "claudeAgent", "auto", false, true, undefined],
    ["another instance", "codex", "steer", true, true, "queued_turn"],
    ["another instance with Auto", "codex", "auto", true, true, "queued_turn"],
  ] as const)("on %s", async (_name, runningInstance, mode, canSteer, checks, intent) => {
    const { input, sender } = setup();
    const running: SendInput = {
      ...input,
      phase: "running",
      activeRunRef: {
        runs: [{ id: "run:2", providerInstanceId: ProviderInstanceId.make(runningInstance) }],
        activeRunId: "run:2",
        canSteer,
      },
      resumeCompaction: null,
    };
    await using _screen = await render(<Harness input={running} sender={sender} />);
    await act(() => sender.current!.onSend(undefined, mode));
    expect(mocks.confirmAccount).toHaveBeenCalledTimes(checks ? 1 : 0);
    expect(running.anchorNewTurn).toHaveBeenCalledTimes(intent === "queued_turn" ? 0 : 1);
    const update = vi.mocked(running.setOptimisticUserMessages).mock.calls[0]![0];
    expect(typeof update === "function" ? update([]).at(-1)?.inputIntent : undefined).toBe(intent);
  });
});

describe("resume compaction dispatch", () => {
  it("sends once to live Codex despite stale parent Claude eligibility", async () => {
    const { input, sender } = setup(ProviderDriverKind.make("codex"));
    await using _screen = await render(<Harness input={input} sender={sender} />);
    await act(() => sender.current!.onSend());
    expect(mocks.startTurn).toHaveBeenCalledTimes(1);
    expect(mocks.startTurn).toHaveBeenCalledWith(
      expect.objectContaining({
        input: expect.objectContaining({
          modelSelection: { instanceId: "codex", model: "gpt-6.1-sol" },
          dispatchMode: "auto",
          message: expect.objectContaining({
            text: "Keep the attachment",
            attachments: [expect.objectContaining({ id: "uploaded-image" })],
          }),
        }),
      }),
    );
  });

  it.each(["replaced", "refreshed", "usage-refreshed", "compacted"])(
    "drops compaction and forced queueing when the source is %s during upload",
    async (change) => {
      const { input, sender } = setup();
      let finishUpload!: () => void;
      const upload = new Promise<void>((resolve) => {
        finishUpload = resolve;
      });
      let markStarted!: () => void;
      const started = new Promise<void>((resolve) => {
        markStarted = resolve;
      });
      mocks.refreshUploads.mockImplementation(() => {
        markStarted();
        return upload;
      });
      await using _screen = await render(<Harness input={input} sender={sender} />);
      const send = sender.current!.onSend();
      await started;
      if (change === "replaced") mocks.destinationProviderThreadId = "replacement-conversation";
      else if (change === "refreshed") mocks.contextUpdatedAt = "2026-10-26T19:00:00.000Z";
      else if (change === "usage-refreshed") mocks.usageUpdatedAt = "2026-10-26T19:00:00.000Z";
      else mocks.contextTokens = 1_000;
      await act(async () => {
        finishUpload();
        await send;
      });
      expect(mocks.startTurn).toHaveBeenCalledTimes(1);
      expect(mocks.startTurn).toHaveBeenCalledWith(
        expect.objectContaining({
          input: expect.objectContaining({
            dispatchMode: "auto",
            message: expect.objectContaining({
              text: "Keep the attachment",
              attachments: [expect.objectContaining({ id: "uploaded-image" })],
            }),
          }),
        }),
      );
    },
  );

  it.each(["claudeAgent", "codex"])(
    "compacts the saved Claude destination when returning from %s",
    async (currentProvider) => {
      const { input, sender } = setup(
        ProviderDriverKind.make("claudeAgent"),
        "Keep the attachment",
        currentProvider,
      );
      await using _screen = await render(<Harness input={input} sender={sender} />);
      await act(() => sender.current!.onSend());
      expect(mocks.startTurn).toHaveBeenCalledTimes(1);
      expect(mocks.startTurn.mock.calls[0]![0].input).toMatchObject({
        message: { text: "Keep the attachment" },
        modelSelection: { instanceId: "claudeAgent" },
        dispatchMode: "queue",
        compactFirst: true,
      });
    },
  );
});

it.each(["ready", "running"] as const)("opens /thread-usage locally while %s", async (phase) => {
  const { input, sender } = setup(ProviderDriverKind.make("codex"), " /thread-usage ");
  await using _screen = await render(<Harness input={{ ...input, phase }} sender={sender} />);
  await sender.current!.onSend();
  expect(input.openThreadUsage).toHaveBeenCalledOnce();
  expect(mocks.startTurn).not.toHaveBeenCalled();
  expect(input.beginLocalDispatch).not.toHaveBeenCalled();
  expect(input.promptRef.current).toBe("");
});

it.each(["/thread-usage", "/usage-limits"])(
  "clears %s from the custom answer only",
  async (command) => {
    const { input, sender } = setup(ProviderDriverKind.make("codex"), command);
    const handle = input.composerRef.current!;
    const context = handle.getSendContext();
    const clearCommandAnswer = vi.fn(() => true);
    const openUsageLimits = vi.fn(() => true);
    useComposerDraftStore.getState().setPrompt(input.composerDraftTarget, "Saved draft");
    await using _screen = await render(
      <Harness
        input={{
          ...input,
          composerRef: {
            current: {
              ...handle,
              clearCommandAnswer,
              getSendContext: () => ({ ...context, answeringPendingUserInput: true }),
            },
          },
          activePendingUserInput: {
            requestId: RuntimeRequestId.make("request"),
            createdAt: "2026-12-27T10:00:00Z",
            questions: [],
            responseCapability: "live",
            dismissible: false,
          },
          usageLimitsOffered: true,
          usageLimitsKey: "test",
          openUsageLimits,
        }}
        sender={sender}
      />,
    );
    await sender.current!.onSend();
    expect(
      command === "/thread-usage" ? input.openThreadUsage : openUsageLimits,
    ).toHaveBeenCalledOnce();
    expect(clearCommandAnswer).toHaveBeenCalledWith(command);
    expect(readComposerDraftPrompt(input.composerDraftTarget)).toBe("Saved draft");
    expect(input.onAdvanceActivePendingUserInput).not.toHaveBeenCalled();
    expect(mocks.startTurn).not.toHaveBeenCalled();
    useComposerDraftStore.getState().setPrompt(input.composerDraftTarget, "");
  },
);
