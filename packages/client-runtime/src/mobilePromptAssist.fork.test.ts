import {
  EnvironmentId,
  ProjectId,
  RuntimeRequestId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  ComposerContextId,
  type ReviewCommentContextRecord,
  type PreviewAnnotationContextRecord,
} from "@t3tools/contracts/composerContext";
import type { PromptCleanupResult } from "@t3tools/contracts/promptAssist.fork";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { formatComposerContextReference } from "@t3tools/shared/composerContextReferences";
import * as Effect from "effect/Effect";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { mSource } from "gt-i18n";
import { describe, expect, it } from "vite-plus/test";
import {
  captureDraft,
  createMobilePromptAssist,
  editDictionary,
  editMobileDraft,
  promptCleanupModels,
  type MobileAssistInput,
  type MobileDraft,
} from "./mobilePromptAssist.fork.ts";
import { chooseAsker } from "./promptHelper.fork.ts";
import {
  makeThreadRequestsResolvedAnnouncer,
  onThreadRequestsResolved,
  userInputDraftKey,
  type ThreadRequestsResolved,
} from "./state/threadRequests.ts";
import { v2ThreadShell } from "./state/orchestrationV2TestFixtures.ts";

const review: ReviewCommentContextRecord = {
  version: 1,
  contextId: ComposerContextId.make("review-comment_01"),
  label: "a.ts L2",
  kind: "review-comment",
  sectionId: "src/a.ts",
  sectionTitle: "File",
  filePath: "src/a.ts",
  startIndex: 1,
  endIndex: 1,
  rangeLabel: "L2",
  text: "nmae",
  diff: "+const teh = 1",
};
const annotation: PreviewAnnotationContextRecord = {
  version: 1,
  contextId: ComposerContextId.make("preview-annotation_02"),
  label: "to smal",
  kind: "preview-annotation",
  annotationId: "02",
  pageUrl: "https://example.org",
  pageTitle: "Test",
  comment: "to smal",
  targetSummary: "title",
  styleChanges: [],
};
const link = formatComposerContextReference(review);
const reviewDraft: MobileDraft = {
  text: "se " + link + " adn " + formatComposerContextReference(annotation) + " ",
  records: [review, annotation],
  attachmentIds: ["photo"],
};
const empty: MobileDraft = { text: "", records: [], attachmentIds: [] };
const clean: PromptCleanupResult = {
  text: "See ⟦1⟧ and ⟦2⟧",
  comments: [
    { n: 1, text: "Name" },
    { n: 2, text: "Too small" },
  ],
  note: "Check ⟦1⟧",
  suggestion: "Inspect ⟦1⟧",
  missingFiles: [],
};
const instanceId = ProviderInstanceId.make("claude");
const ref = { environmentId: EnvironmentId.make("test"), threadId: v2ThreadShell.id };
const requestId = RuntimeRequestId.make("both");
const selection = { instanceId, model: "claude" };
type Dependencies = Parameters<typeof createMobilePromptAssist>;

// Exercise real atom commands and projections without a server or a native bridge.
function fixture(initial: MobileDraft, reply = clean, driver = "claudeAgent") {
  const registry = AtomRegistry.make();
  const calls: Array<{ name: string; input: unknown }> = [];
  const command = (name: string) => ({
    label: name,
    permissionAtom: () => Atom.make(true),
    run: (_: unknown, { input }: { input: unknown }) =>
      Effect.sync(() => {
        calls.push({ name, input });
        return name === "cleanup" ? reply : {};
      }),
  });
  const commands = {
    startTurn: command("turn"),
    forkSideChat: command("fork"),
    create: command("create"),
    interruptTurn: command("stop"),
    delete: command("delete"),
  } as unknown as Dependencies[1];
  const config = Atom.make({
    environment: { capabilities: { promptCleanup: true, promptHelper: true } },
    settings: { promptCleanupProtectsCode: true, promptWritingInstructions: "Write briefly." },
    providers: [{ instanceId, driver }],
  });
  const server = {
    configValueAtom: () => config,
    cleanUpPrompt: command("cleanup"),
  } as unknown as Dependencies[3];
  const parent = Atom.make<unknown>({
    projection: { thread: { ...v2ThreadShell, modelSelection: selection } },
  }).pipe(Atom.keepAlive);
  const thread = Atom.make<unknown>(null).pipe(Atom.keepAlive);
  const requests = Atom.make<unknown>({ userInputs: [] }).pipe(Atom.keepAlive);
  const answer = Atom.make("").pipe(Atom.keepAlive);
  const details = {
    quietThreadAtom: (target: { threadId: ThreadId }) =>
      target.threadId === ref.threadId ? parent : thread,
    pendingRequestsAtom: () => requests,
    assistantMessageTextAtom: () => answer,
  } as unknown as Dependencies[2];
  let sequence = 0;
  const assist = createMobilePromptAssist(registry, commands, details, server, () =>
    String(++sequence).padStart(8, "0"),
  );
  let draft = initial;
  const editor = Atom.make<MobileDraft | null>(null).pipe(Atom.keepAlive);
  const attachments = Atom.make<readonly string[]>([]).pipe(Atom.keepAlive);
  const comments = Atom.make<readonly string[]>([]).pipe(Atom.keepAlive);
  let preview = "";
  const input: MobileAssistInput = {
    ref,
    projectId: v2ThreadShell.projectId,
    modelSelection: selection,
    runtimeMode: "full-access",
    hasThread: true,
    draftAtoms: () => [editor, attachments, comments],
    read: () => draft,
    replace: (value) => {
      draft = value;
    },
    available: true,
    busy: () => false,
    dictionary: [{ term: "Widget", aliases: ["widge"] }],
  };
  const run = () => registry.get(assist.run(ref));
  const status = () => registry.get(assist.progress(ref));
  const settle = () => assist.settle(input, mSource);
  const present = () =>
    assist.presentation(
      input,
      run(),
      mSource,
      () => {},
      (_title, text) => {
        preview = text;
      },
    );
  const press = (label: string) => {
    const action = present().actions.find((button) => button.label === label);
    expect(action).toBeDefined();
    action!.onPress();
  };
  const finish = (text: string) => {
    const helper = status()!.run.helper;
    registry.set(answer, "<draft-" + helper.mark + ">" + text + "</draft-" + helper.mark + ">");
    registry.set(thread, {
      projection: {
        runs: [{ id: "1", userMessageId: helper.messageId, status: "completed" }],
        runtimeRequests: [],
        turnItems: [
          { id: "step", runId: "1", type: "file_search", pattern: "src/*" },
          { id: "item", runId: "1", type: "assistant_message" },
        ],
      },
    });
  };
  return {
    assist,
    input,
    calls,
    run,
    status,
    settle,
    present,
    press,
    finish,
    registry,
    requests,
    parent,
    editor,
    attachments,
    comments,
    preview: () => preview,
    [Symbol.dispose]: () => registry.dispose(),
  };
}

describe("prompt-cleanup on mobile", () => {
  it("captures the flushed edit and selection and abandons actions when the page changes", async () => {
    using f = fixture({ ...empty, text: "old" });
    let range = { start: 0, end: 3 };
    await f.assist.start({ ...f.input, flush: async () => false }, "helper", mSource);
    expect(f.calls).toEqual([]);
    await f.assist.start(
      {
        ...f.input,
        selection: () => range,
        flush: async () => {
          f.input.replace({ ...empty, text: "keep corrected" });
          range = { start: 5, end: 14 };
          return true;
        },
      },
      "cleanup",
      mSource,
    );
    expect(f.calls).toEqual([
      { name: "cleanup", input: expect.objectContaining({ text: "corrected" }) },
    ]);
  });
  it("masks objects, shows the note and suggestion, then undoes text, chips and comments together", async () => {
    using f = fixture(reviewDraft);
    await f.assist.start(f.input, "cleanup", mSource);
    expect(f.calls).toEqual([
      {
        name: "cleanup",
        input: expect.objectContaining({
          text: "se ⟦1⟧ adn ⟦2⟧",
          dictionary: f.input.dictionary,
          objects: [
            expect.objectContaining({ quote: review.diff, comment: review.text }),
            expect.objectContaining({ comment: annotation.comment }),
          ],
        }),
      },
    ]);
    f.settle();
    expect(f.input.read()).toMatchObject({
      text:
        "See " +
        link +
        " and [Too small](t3-context://v1/preview-annotation/preview-annotation_02) ",
      records: [{ text: "Name", diff: review.diff }, { comment: "Too small" }],
    });
    expect(f.present().lines).toContain("Check a.ts L2");
    expect(f.present().lines).toContain("Inspect a.ts L2");
    f.press("Apply suggestion");
    expect(f.input.read().text).toBe("Inspect " + link + " ");
    f.press("Undo");
    expect(f.input.read()).toEqual(reviewDraft);
  });

  it("exposes a long note, the full alternative and every warning without unbounded composer rows", async () => {
    const text = "The full alternative. ".repeat(24);
    const note = "Consider this. ".repeat(16);
    using f = fixture(
      { ...empty, text: "se [a](src/a.ts) and [b](src/b.ts) with [c](src/c.ts) " },
      { ...clean, text: "See ⟦1⟧ and ⟦2⟧ with ⟦3⟧", note, suggestion: text },
    );
    await f.assist.start(f.input, "cleanup", mSource);
    f.settle();
    const before = f.input.read();
    expect(f.present().lines.length).toBeLessThanOrEqual(3);
    f.press("Show more");
    expect(f.preview()).toContain(text);
    expect(f.preview()).toContain(note);
    expect(f.preview()).toContain("src/b.ts");
    expect(f.input.read()).toBe(before);
  });

  it("keeps file chips inside protected code when a suggestion omits them", async () => {
    const file = {
      version: 1,
      kind: "file",
      contextId: ComposerContextId.make("file_a"),
      attachmentId: "a",
      label: "a.txt",
      name: "a.txt",
      mimeType: "text/plain",
      sizeBytes: 10,
    } as const;
    const chip = formatComposerContextReference(file);
    const initial = { text: "plz `" + chip + "`", records: [file], attachmentIds: ["a"] };
    using f = fixture(initial, {
      ...clean,
      text: "Please ⟦1⟧",
      comments: [],
      suggestion: "Do this",
    });
    await f.assist.start(f.input, "cleanup", mSource);
    f.settle();
    f.press("Apply suggestion");
    expect(f.input.read().text).toContain(chip);
    f.press("Undo");
    expect(f.input.read()).toEqual(initial);
  });

  it("keeps Nitro pending comments separate and protects paths even inside edited comments", () => {
    const before = { ...empty, text: "plz  ", pending: [{ ...review, text: "fix src/a.ts" }] };
    const snapshot = captureDraft(before, undefined, true);
    const change = (text: string) =>
      editMobileDraft(snapshot, { ...clean, text: "Please ⟦1⟧", comments: [{ n: 1, text }] }).after;
    expect(change("Fix src/b.ts").pending).toEqual(before.pending);
    expect(change("Fix src/a.ts")).toMatchObject({
      text: "Please",
      pending: [{ text: "Fix src/a.ts" }],
    });
    const selected = captureDraft(before, { start: 0, end: 3 }, true);
    expect(editMobileDraft(selected, { ...clean, text: "Please" }).after).toEqual({
      ...before,
      text: "Please  ",
    });
  });

  it.each(["⟦2⟧ ⟦1⟧", "⟦1⟧", "⟦1⟧ ⟦1⟧ ⟦2⟧", "⟦1⟧ ⟦2⟧ ⟦3⟧"])(
    "rejects invalid placeholders %s",
    async (text) => {
      using f = fixture(reviewDraft, { ...clean, text });
      await f.assist.start(f.input, "cleanup", mSource);
      f.settle();
      expect(f.run()?.phase).toBe("failed");
      expect(f.input.read()).toBe(reviewDraft);
    },
  );

  it.each(["edit", "send", "undo edit", "attachment", "comment", "stop"])(
    "does not overwrite a concurrent %s",
    async (action) => {
      using f = fixture(reviewDraft);
      const pending = f.assist.start(f.input, "cleanup", mSource);
      if (action === "edit") f.input.replace({ ...reviewDraft, text: "keep" });
      if (action === "send") f.assist.sending(ref, f.input.read().text);
      if (action === "undo edit") f.input.replace({ ...reviewDraft, revision: {} });
      if (action === "attachment") f.input.replace({ ...reviewDraft, attachmentIds: [] });
      if (action === "comment")
        f.input.replace({ ...reviewDraft, records: [{ ...review, text: "new" }] });
      if (action === "stop") f.assist.stop(ref);
      const current = f.input.read();
      await pending;
      f.settle();
      expect(f.input.read()).toBe(current);
      if (action === "stop") expect(f.run()).toBeUndefined();
      else expect(f.present().actions.map((b) => b.label)).toContain("Copy result");
    },
  );
});

describe("thread-usage with prompt assistance", () => {
  it("blocks both model actions even when a stale button is tapped after typing the local command", async () => {
    using f = fixture({ ...empty, text: "please edit" });
    const actions = f.present().actions;
    expect(actions.map((action) => action.label)).toEqual(["Clean up", "Help me write"]);
    expect(actions.map((action) => action.command)).toEqual([
      "composer.cleanUp",
      "composer.helpMeWrite",
    ]);
    f.input.replace({ ...empty, text: "  /thread-usage\n" });
    expect(f.present().actions).toEqual([]);
    for (const action of actions) action.onPress();
    await f.assist.start(f.input, "cleanup", mSource);
    await f.assist.start(f.input, "helper", mSource);
    expect(f.calls).toEqual([]);
    expect(f.run()).toBeUndefined();
  });

  it("preserves an in-progress helper and its undo and refine actions across a local report", async () => {
    using f = fixture(empty);
    await f.assist.start(f.input, "helper", mSource);
    const helper = f.status()!.ref;
    f.assist.sending(ref, " /thread-usage ");
    f.finish("draft");
    f.settle();
    f.settle();
    expect(f.input.read().text).toBe("draft");
    f.assist.sending(ref, "/thread-usage");
    expect(f.present().actions.map((action) => action.label)).toEqual(
      expect.arrayContaining(["Undo", "Refine again"]),
    );
    await f.assist.start(f.input, "helper", mSource);
    expect(f.status()?.ref).toEqual(helper);
    f.finish("refined");
    f.settle();
    f.settle();
    f.assist.sending(ref, "/thread-usage");
    f.press("Undo");
    expect(f.input.read().text).toBe("draft");
  });

  it.each(["/usage", "/thread-usage extra", "/THREAD-USAGE"])(
    "still guards actual sends of %s",
    async (text) => {
      using f = fixture({ ...empty, text });
      expect(f.present().actions.map((action) => action.label)).toEqual([
        "Clean up",
        "Help me write",
      ]);
      await f.assist.start(f.input, "helper", mSource);
      f.assist.sending(ref, text);
      f.finish("late result");
      f.settle();
      f.settle();
      expect(f.input.read().text).toBe(text);
      expect(f.present().actions.map((action) => action.label)).toContain("Replace draft");
    },
  );
});

describe("prompt-helper on mobile", () => {
  it("asks on the hidden thread, keeps the open card stable, waits, and refines on that thread", async () => {
    using f = fixture(empty);
    await f.assist.start(f.input, "helper", mSource);
    const first = f.status()!;
    expect(first.ref.threadId).not.toBe(ref.threadId);
    expect(f.calls).toMatchObject([
      {
        name: "fork",
        input: {
          sourceThreadId: ref.threadId,
          targetThreadId: first.ref.threadId,
          promptHelper: true,
        },
      },
      {
        name: "turn",
        input: {
          threadId: first.ref.threadId,
          message: { text: expect.stringContaining("Write briefly."), attachments: [] },
        },
      },
    ]);
    f.registry.set(f.requests, { userInputs: [{ requestId, responseCapability: "live" }] });
    expect(f.status()?.question?.requestId).toBe(requestId);
    const both = { main: true, helper: true };
    expect(chooseAsker(both, null)).toBe("main");
    expect(chooseAsker(both, "helper")).toBe("helper");
    expect(userInputDraftKey(ref.environmentId, first.ref.threadId, requestId)).not.toEqual(
      userInputDraftKey(ref.environmentId, ref.threadId, requestId),
    );
    f.finish("Draft one");
    expect(f.status()?.steps).toEqual(["src/*"]);
    f.settle();
    expect(f.input.read()).toBe(empty);
    f.registry.set(f.requests, { userInputs: [] });
    f.settle();
    f.assist.settle({ ...f.input, busy: () => true }, mSource);
    expect(f.input.read()).toBe(empty);
    f.settle();
    expect(f.input.read().text).toBe("Draft one");
    expect(f.present().actions.map((b) => b.label)).toContain("Refine again");
    await f.assist.start(f.input, "helper", mSource);
    expect(f.status()?.ref).toEqual(first.ref);
    expect(f.status()?.run.helper.mark).not.toBe(first.run.helper.mark);
    expect(f.calls.map((c) => c.name)).toEqual(["fork", "turn", "turn"]);
    f.finish("Draft two");
    f.settle();
    f.settle();
    expect(f.input.read().text).toBe("Draft two");
    f.press("Undo");
    expect(f.input.read().text).toBe("Draft one");
  });

  it.each(["editor", "attachments", "comments"] as const)(
    "remembers a reverted %s edit on an empty draft",
    async (store) => {
      using f = fixture({ ...empty, revision: null });
      await f.assist.start(f.input, "helper", mSource);
      if (store === "editor") {
        f.registry.set(f.editor, { ...empty, text: "temporary" });
        f.registry.set(f.editor, null);
      } else {
        f.registry.set(f[store], ["added"]);
        f.registry.set(f[store], []);
      }
      f.finish("After reverting");
      f.settle();
      f.settle();
      expect(f.input.read().text).toBe("");
      f.press("Replace draft");
      expect(f.input.read().text).toBe("After reverting");
    },
  );

  it("does not apply a helper result after the new chat changes projects", async () => {
    using f = fixture(empty);
    await f.assist.start({ ...f.input, hasThread: false }, "helper", mSource);
    f.finish("wrong project");
    f.assist.settle(
      { ...f.input, hasThread: false, projectId: ProjectId.make("another") },
      mSource,
    );
    expect(f.run()).toBeUndefined();
    expect(f.input.read()).toBe(empty);
  });

  it("uses the parent provider even with an unsent selection and excludes nested side chats", () => {
    using f = fixture(empty);
    expect(
      f.assist.options({ ...f.input, modelSelection: v2ThreadShell.modelSelection }).helper,
    ).toBe(true);
    f.registry.set(f.parent, { projection: { thread: v2ThreadShell } });
    expect(f.assist.options(f.input).helper).toBe(false);
    f.registry.set(f.parent, {
      projection: {
        thread: { ...v2ThreadShell, modelSelection: selection, lineage: { sideChat: true } },
      },
    });
    expect(f.assist.options(f.input).helper).toBe(false);
  });

  it("never submits a helper turn to an unsupported driver", async () => {
    using f = fixture(empty, clean, "codex");
    await f.assist.start(f.input, "helper", mSource);
    expect(f.calls).toEqual([]);
  });

  it("keeps a pending helper on navigation or cancellation and disposes only the discarded draft", async () => {
    using f = fixture(empty);
    await f.assist.start({ ...f.input, hasThread: false, unsentKey: "draft-a" }, "helper", mSource);
    f.registry.set(f.requests, { userInputs: [{ requestId, responseCapability: "live" }] });
    const helper = f.status()!.ref.threadId;
    const unmount = f.registry.mount(f.assist.run(ref));
    unmount();
    const task = { environmentId: ref.environmentId, draftKey: "draft-a" };
    f.assist.onDraftDiscardDecision(task, false);
    f.assist.onDraftDiscardDecision({ ...task, draftKey: "draft-b" }, true);
    expect(f.status()?.question?.requestId).toBe(requestId);
    expect(f.calls.some((c) => c.name === "stop" || c.name === "delete")).toBe(false);
    f.assist.onDraftDiscardDecision(task, true);
    expect(f.run()).toBeUndefined();
    expect(f.calls).toContainEqual({ name: "stop", input: { threadId: helper } });
    await expect
      .poll(() => f.calls)
      .toContainEqual({ name: "delete", input: { threadId: helper } });
  });
  it("keeps undo after a failed or cancelled send and clears it on success", async () => {
    using f = fixture(empty);
    await f.assist.start(f.input, "helper", mSource);
    f.finish("a useful draft");
    f.settle();
    f.settle();
    f.assist.sending(ref, f.input.read().text);
    f.settle();
    expect(f.present().actions.map((b) => b.label)).toContain("Undo");
    f.assist.sent(ref);
    expect(f.run()).toBeUndefined();
  });
  it("creates an unsent draft's own helper and interrupts only that helper", async () => {
    using f = fixture(empty);
    await f.assist.start({ ...f.input, hasThread: false }, "helper", mSource);
    const helper = f.status()!.ref.threadId;
    f.press("Stop");
    expect(f.calls).toContainEqual({
      name: "create",
      input: expect.objectContaining({ promptHelperFor: ref.threadId, threadId: helper }),
    });
    expect(f.calls).toContainEqual({ name: "stop", input: { threadId: helper } });
    expect(f.run()).toBeUndefined();
  });

  it("offers replacement only by choice, preserving the user's intervening edit for undo", async () => {
    using f = fixture(empty);
    await f.assist.start(f.input, "helper", mSource);
    f.input.replace({ ...empty, text: "mine" });
    f.finish("written");
    f.settle();
    f.settle();
    expect(f.input.read().text).toBe("mine");
    f.press("Replace draft");
    expect(f.input.read().text).toBe("written");
    f.press("Undo");
    expect(f.input.read().text).toBe("mine");
  });

  it("never recovers cancelled helper answers into the draft", () => {
    const events: ThreadRequestsResolved[] = [];
    const off = onThreadRequestsResolved((event) => events.push(event));
    try {
      const announce = makeThreadRequestsResolvedAnnouncer(ref.environmentId, ref.threadId);
      announce([{ id: requestId, status: "pending" }], true);
      announce([{ id: requestId, status: "cancelled" }], true);
      expect(events.at(-1)).toMatchObject({ pendingRequestIds: [], unansweredRequestIds: [] });
    } finally {
      off();
    }
  });
});

it("validates dictionary aliases and exposes only common text models", () => {
  const words = editDictionary([], 0, " Widget ", "widge, widg")!;
  expect(words).toEqual([{ term: "Widget", aliases: ["widge", "widg"] }]);
  expect(editDictionary(words, 1, "WIDGE", "")).toBeNull();
  expect(editDictionary(words, 0, "", "")).toEqual([]);
  const catalog = (slugs: string[]) => [
    {
      instanceId,
      models: slugs.map((slug) => ({ slug, supportsTextGeneration: slug !== "voice" })),
    },
  ];
  const catalogs = [
    catalog(["voice", "local", "claude"]),
    catalog(["voice", "claude"]),
  ] as unknown as Parameters<typeof promptCleanupModels>[0];
  expect(promptCleanupModels(catalogs)).toEqual([selection]);
  const blocked = catalogs[0]!.map((provider) => ({ ...provider, supportsTextGeneration: false }));
  expect(promptCleanupModels([blocked, ...catalogs])).toEqual([]);
  expect(promptCleanupModels([...catalogs, blocked])).toEqual([]);
});
