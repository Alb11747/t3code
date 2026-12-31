import { CommandId, MessageId, ThreadId, type ProjectId } from "@t3tools/contracts/baseSchemas";
import {
  type ComposerContextRecord,
  type ReviewCommentContextRecord,
  COMPOSER_CONTEXT_PREVIEW_COMMENT_MAX_CHARS,
  COMPOSER_CONTEXT_REVIEW_TEXT_MAX_CHARS,
} from "@t3tools/contracts/composerContext";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  PROMPT_CLEANUP_MAX_CHARS,
  PROMPT_CLEANUP_MAX_OBJECTS,
  PROMPT_HELPER_DRIVERS,
  type PromptCleanupResult,
} from "@t3tools/contracts/promptAssist.fork";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import { SpeechCustomWords } from "@t3tools/contracts/speech";
import {
  formatComposerContextReference,
  sanitizeComposerContextLabel,
  collectComposerContextReferences,
} from "@t3tools/shared/composerContextReferences";
import {
  buildPromptHelperMessage,
  promptHelperRetryMessage,
  promptObjectLegend,
  namePromptObjects,
  type MentionChange,
} from "@t3tools/shared/promptAssist.fork";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";
import { msg } from "gt-i18n";

import { snapshotPrompt, restorePromptEdit, isSafeCleanup } from "./promptAssist.fork.ts";
import { promptHelperReply, readWrittenPrompt, waitsAfterRestart } from "./promptHelper.fork.ts";
import { threadKey } from "./state/entities.ts";
import { atomCommandFailureMessage, runAtomCommand } from "./state/runtime.ts";
import type { createThreadEnvironmentAtoms } from "./state/threadCommands.ts";
import type { createServerEnvironmentAtoms } from "./state/server.ts";
import type { createEnvironmentThreadDetailAtoms } from "./state/threadDetail.ts";

export interface MobileDraft {
  /** The immutable store entry changes even when an edit or a send is later reverted. */
  readonly revision?: object | null;
  readonly text: string;
  readonly records: ReadonlyArray<ComposerContextRecord>;
  /** Nitro sends pending review comments alongside inline chips. */
  readonly pending?: ReadonlyArray<ReviewCommentContextRecord>;
  readonly attachmentIds: ReadonlyArray<string>;
}

export const sameDraft = (a: MobileDraft, b: MobileDraft) =>
  a.text === b.text &&
  JSON.stringify(a.attachmentIds) === JSON.stringify(b.attachmentIds) &&
  JSON.stringify(a.records) === JSON.stringify(b.records) &&
  JSON.stringify(a.pending) === JSON.stringify(b.pending);

const sameContext = (a: MobileDraft, b: MobileDraft) => sameDraft({ ...a, text: b.text }, b);

export function captureDraft(
  before: MobileDraft,
  selection: { start: number; end: number } | undefined,
  protectCode: boolean,
) {
  const words = new Map<string, { quote?: string; comment: string }>();
  for (const record of [...before.records, ...(before.pending ?? [])]) {
    if (record.kind === "review-comment" && "diff" in record)
      words.set(record.contextId, { quote: record.diff, comment: record.text });
    if (record.kind === "preview-annotation" && "comment" in record)
      words.set(record.contextId, { comment: record.comment });
  }
  const tail = before.pending?.map(formatComposerContextReference).join(" ") ?? "";
  const prompt = tail ? before.text + "\n" + tail : before.text;
  return snapshotPrompt({ prompt, before }, words, selection, protectCode);
}
type Capture = ReturnType<typeof captureDraft>;

export function editMobileDraft(snapshot: Capture, result: PromptCleanupResult) {
  const { before } = snapshot.draft;
  const comments = new Map<string, string>();
  const edit = restorePromptEdit(snapshot, result, ({ contextId, source, kind }, comment) => {
    if (kind === "annotation") {
      if (comment.length > COMPOSER_CONTEXT_PREVIEW_COMMENT_MAX_CHARS) return source;
      const record = before.records.find((entry) => entry.contextId === contextId);
      if (record?.kind === "preview-annotation" && "comment" in record) {
        comments.set(contextId, comment);
        return formatComposerContextReference({ ...record, label: comment });
      }
    }
    if (kind === "review-comment") comments.set(contextId, comment);
    return source;
  });
  const review = (record: ReviewCommentContextRecord) => {
    const text = comments.get(record.contextId);
    return text && text.length <= COMPOSER_CONTEXT_REVIEW_TEXT_MAX_CHARS
      ? { ...record, text }
      : record;
  };
  const records = before.records.map((record) => {
    if (record.kind === "review-comment" && "diff" in record) return review(record);
    const comment = comments.get(record.contextId);
    return record.kind === "preview-annotation" &&
      "comment" in record &&
      comment &&
      comment.length <= COMPOSER_CONTEXT_PREVIEW_COMMENT_MAX_CHARS
      ? { ...record, comment, label: sanitizeComposerContextLabel(comment, record.kind) }
      : record;
  });
  // The mask can subsume a whole chip inside a protected code span.
  const original = new Set(
    collectComposerContextReferences(before.text).map((ref) => ref.contextId),
  );
  const draft = (text: string): MobileDraft => {
    // File-backed chips own the local attachment. Never orphan its bytes when
    // applying a suggestion or a helper reply that forgot one.
    const named = new Set(collectComposerContextReferences(text).map((ref) => ref.contextId));
    for (const record of records) {
      if (
        "attachmentId" in record &&
        !named.has(record.contextId) &&
        original.has(record.contextId)
      )
        text = text.trimEnd() + " " + formatComposerContextReference(record) + " ";
    }
    if (!before.pending?.length) return { ...before, text, records };
    // Pending comments are sent separately. Preserve whitespace outside the selected range.
    const tail = before.pending.map(formatComposerContextReference).join(" ");
    if (text.trimEnd().endsWith("\n" + tail)) {
      text = text.trimEnd().slice(0, -tail.length - 1);
    } else {
      for (const record of before.pending)
        text = text.replaceAll(formatComposerContextReference(record), "");
      text = text.trimEnd();
    }
    return { ...before, text, records, pending: before.pending.map(review) };
  };
  return {
    after: draft(edit.text),
    note: edit.note,
    suggestion: edit.suggestion
      ? {
          draft: draft(edit.suggestion.text),
          preview: namePromptObjects(snapshot.masked, result.suggestion ?? ""),
          changes: edit.suggestion.changes,
        }
      : null,
  };
}

export const isDictionary = Schema.is(SpeechCustomWords);
export function editDictionary(
  words: SpeechCustomWords,
  index: number,
  term: string,
  aliases: string,
): SpeechCustomWords | null {
  const next = words.slice();
  if (!term.trim()) next.splice(index, 1);
  else
    next[index] = {
      term: term.trim(),
      aliases: aliases
        .split(",")
        .map((value) => value.trim())
        .filter(Boolean),
    };
  return isDictionary(next) ? next : null;
}

type Resolve = NonNullable<Parameters<typeof atomCommandFailureMessage>[1]>;
interface Helper {
  readonly ref: ScopedThreadRef;
  readonly messageId: MessageId;
  readonly mark: string;
  readonly forDraft: boolean;
  readonly projectId: ProjectId;
  readonly runtimeMode: RuntimeMode;
  readonly retried?: boolean;
}
type Edit = ReturnType<typeof editMobileDraft>;
type Run = { readonly projectId: ProjectId | null } & (
  | { phase: "cleanup"; capture: Capture; abort: AbortController }
  | { phase: "helper"; capture: Capture; helper: Helper }
  | {
      phase: "ready";
      before: MobileDraft;
      edit: Edit;
      helper?: Helper;
      changes: ReadonlyArray<MentionChange>;
    }
  | { phase: "failed"; message: string }
  | {
      phase: "applied";
      before: MobileDraft;
      edit: Edit;
      helper?: Helper;
      changes: ReadonlyArray<MentionChange>;
      dismissed?: boolean;
    }
);

export interface MobileAssistInput {
  readonly ref: ScopedThreadRef;
  readonly projectId: ProjectId | null;
  readonly modelSelection: ModelSelection | null;
  readonly runtimeMode: RuntimeMode;
  readonly hasThread: boolean;
  readonly branch?: string | null;
  readonly worktreePath?: string | null;
  readonly unsentKey?: string;
  readonly flush?: () => Promise<boolean>;
  /** Per-draft subscriptions catch edits even when the store returns to the same empty value. */
  readonly draftAtoms: () => ReadonlyArray<Atom.Atom<unknown>>;
  readonly read: () => MobileDraft;
  readonly replace: (draft: MobileDraft) => void;
  readonly selection?: () => { start: number; end: number } | null | undefined;
  readonly dictionary: SpeechCustomWords;
  readonly available: boolean;
  readonly busy: () => boolean;
}

/** A local report neither sends a message nor supplies material for a prompt model. */
const isLocalReport = (text: string) => text.trim() === "/thread-usage";

export function createMobilePromptAssist(
  registry: AtomRegistry.AtomRegistry,
  commands: Pick<
    ReturnType<typeof createThreadEnvironmentAtoms>,
    "startTurn" | "create" | "forkSideChat" | "interruptTurn" | "delete"
  >,
  details: Pick<
    ReturnType<typeof createEnvironmentThreadDetailAtoms>,
    "quietThreadAtom" | "pendingRequestsAtom" | "assistantMessageTextAtom"
  >,
  server: Pick<
    ReturnType<typeof createServerEnvironmentAtoms>,
    "configValueAtom" | "cleanUpPrompt"
  >,
  uuid: () => string,
) {
  // A run outlives its composer, including a switch to another thread.
  const runs = Atom.make<ReadonlyMap<string, Run>>(new Map()).pipe(Atom.keepAlive);
  // A new chat's temporary thread ID can change when its screen is reopened.
  // Match a confirmed discard using the persisted draft key and the environment.
  const unsent = new Map<string, { draftKey: string; ref: ScopedThreadRef }>();
  const current = (key: string) => registry.get(runs).get(key);
  // A draft may return to the same empty value after an edit, an attachment
  // removal or a send. Stop observing on the first mutation or terminal state.
  const watching = new Map<string, Array<() => void>>();
  const changed = (key: string) => {
    const release = watching.get(key);
    watching.delete(key);
    release?.forEach((unsubscribe) => unsubscribe());
  };
  function watch(key: string, input: MobileAssistInput) {
    changed(key);
    if (!input.hasThread && input.unsentKey) {
      unsent.set(key, { draftKey: input.unsentKey, ref: input.ref });
    }
    watching.set(
      key,
      input.draftAtoms().map((source) => registry.subscribe(source, () => changed(key))),
    );
  }
  const write = (key: string, run: Run | null) => {
    if (!run || run.phase === "failed" || run.phase === "applied") changed(key);
    const next = new Map(registry.get(runs));
    if (run) next.set(key, run);
    else {
      next.delete(key);
      unsent.delete(key);
    }
    registry.set(runs, next);
  };
  const unchanged = (key: string, a: MobileDraft, before: MobileDraft) =>
    watching.has(key) && a.revision === before.revision && sameDraft(a, before);
  function sending(ref: ScopedThreadRef, text: string) {
    if (isLocalReport(text)) return;
    const key = threadKey(ref);
    changed(key);
    // Keep Undo through a cancelled account confirmation or failed upload.
    // The composer clears applied results only on a successful handoff.
  }
  function sent(ref: ScopedThreadRef) {
    if (current(threadKey(ref))?.phase === "applied") stop(ref);
  }
  function onDraftDiscardDecision(
    {
      environmentId,
      draftKey,
    }: { readonly environmentId: ScopedThreadRef["environmentId"]; readonly draftKey: string },
    confirmed: boolean,
  ) {
    if (!confirmed) return;
    for (const item of unsent.values()) {
      if (item.ref.environmentId === environmentId && item.draftKey === draftKey) stop(item.ref);
    }
  }
  const state = Atom.family((key: string) => Atom.map(runs, (map) => map.get(key)));
  const progress = Atom.family((key: string) =>
    Atom.make((get) => {
      const run = get(state(key));
      if (run?.phase !== "helper") return null;
      const { ref, messageId } = run.helper;
      const projection = get(details.quietThreadAtom(ref))?.projection ?? null;
      const restarted = projection && waitsAfterRestart(projection, messageId);
      const question =
        get(details.pendingRequestsAtom(ref))?.userInputs.find(
          (entry) =>
            entry.responseCapability === "live" ||
            (restarted && entry.responseCapability === "message"),
        ) ?? null;
      const reply = promptHelperReply(projection, messageId);
      const text =
        reply.state === "done" ? get(details.assistantMessageTextAtom(ref, reply.itemId)) : null;
      const latest = projection?.runs.at(-1);
      const steps =
        projection?.turnItems
          .slice(-20)
          .flatMap((item) => {
            if (item.runId !== latest?.id) return [];
            if (item.type === "command_execution") return [item.description ?? item.input];
            if (item.type === "file_search" && item.pattern) return [item.pattern];
            if (item.type === "dynamic_tool" && item.toolName) return [item.toolName];
            return [];
          })
          .slice(-5) ?? [];
      return { run, question, ref, reply, text, steps };
    }),
  );
  const discard = (helper: Helper) => {
    if (helper.forDraft)
      void runAtomCommand(registry, commands.delete, {
        environmentId: helper.ref.environmentId,
        input: { threadId: helper.ref.threadId },
      });
  };
  function stop(ref: ScopedThreadRef) {
    const key = threadKey(ref);
    const run = current(key);
    write(key, null);
    if (run?.phase === "cleanup") run.abort.abort();
    if (run?.phase === "helper")
      void runAtomCommand(registry, commands.interruptTurn, {
        environmentId: ref.environmentId,
        input: { threadId: run.helper.ref.threadId },
      }).then(() => discard(run.helper));
    else if (run && "helper" in run && run.helper) discard(run.helper);
  }
  const fail = (key: string, run: Run, message: string) => {
    if (current(key) !== run) return;
    if (run.phase === "helper") discard(run.helper);
    write(key, { projectId: run.projectId, phase: "failed", message });
  };
  async function send(
    key: string,
    run: Extract<Run, { phase: "helper" }>,
    text: string,
    m: Resolve,
  ) {
    if (current(key) !== run) return;
    const { ref, messageId, runtimeMode } = run.helper;
    const turn = await runAtomCommand(registry, commands.startTurn, {
      environmentId: ref.environmentId,
      input: {
        commandId: CommandId.make(uuid()),
        threadId: ref.threadId,
        message: { messageId, role: "user", text, attachments: [] },
        runtimeMode,
        interactionMode: "default",
        createdAt: DateTime.formatIso(DateTime.nowUnsafe()),
      },
    });
    if (turn._tag === "Failure") fail(key, run, atomCommandFailureMessage(turn, m));
  }
  function options(input: MobileAssistInput) {
    const { environmentId } = input.ref;
    const config = registry.get(server.configValueAtom(environmentId));
    // forkSideChat inherits the stored thread, not an unsent composer pick.
    const parent = input.hasThread
      ? registry.get(details.quietThreadAtom(input.ref))?.projection.thread
      : null;
    const modelSelection = input.hasThread ? parent?.modelSelection : input.modelSelection;
    const driver = config?.providers.find(
      (provider) => provider.instanceId === modelSelection?.instanceId,
    )?.driver;
    const cleanup =
      config?.environment.capabilities.promptCleanup === true &&
      registry.get(server.cleanUpPrompt.permissionAtom(environmentId));
    const helper =
      config?.environment.capabilities.promptHelper === true &&
      input.projectId !== null &&
      !parent?.lineage.sideChat &&
      parent?.lineage.relationshipToParent !== "subagent" &&
      !parent?.delegatedFrom &&
      driver !== undefined &&
      PROMPT_HELPER_DRIVERS.has(driver);
    return {
      config,
      cleanup,
      helper,
      modelSelection,
      runtimeMode: parent?.runtimeMode ?? input.runtimeMode,
    };
  }
  async function start(input: MobileAssistInput, action: "cleanup" | "helper", m: Resolve) {
    const key = threadKey(input.ref);
    const old = current(key);
    // Native autocorrection can still be ahead of the JS store on the initiating tap.
    // Do not capture text or a selection until the same page acknowledges its edit.
    if (input.flush && (!(await input.flush()) || current(key) !== old)) return;
    const allowed = options(input);
    if (
      !input.available ||
      input.busy() ||
      !allowed[action] ||
      old?.phase === "helper" ||
      old?.phase === "cleanup"
    )
      return;
    const before = input.read();
    if (isLocalReport(before.text)) return;
    const settings = allowed.config?.settings;
    const { environmentId, threadId } = input.ref;
    const { projectId } = input;
    const { modelSelection, runtimeMode } = allowed;
    const tooLong = () =>
      write(key, { projectId, phase: "failed", message: m(msg("This draft is too long.")) });
    if (before.text.length > PROMPT_CLEANUP_MAX_CHARS) return tooLong();
    const capture = captureDraft(
      before,
      action === "cleanup" ? (input.selection?.() ?? undefined) : undefined,
      action === "cleanup" && settings?.promptCleanupProtectsCode !== false,
    );
    const objects = promptObjectLegend(capture.masked.objects);
    if (objects.length > PROMPT_CLEANUP_MAX_OBJECTS) return tooLong();
    const previous = old?.phase === "applied" ? old.helper : undefined;
    const refine =
      action === "helper" &&
      previous &&
      previous.projectId === projectId &&
      before.text.trim() !== ""
        ? previous
        : undefined;
    if (previous && !refine) discard(previous);
    if (action === "cleanup") {
      if (!capture.masked.text) return;
      const abort = new AbortController();
      const run: Run = { projectId, phase: "cleanup", capture, abort };
      watch(key, input);
      write(key, run);
      const reply = await runAtomCommand(
        registry,
        server.cleanUpPrompt,
        {
          environmentId,
          input: {
            projectId,
            threadId: input.hasThread ? threadId : null,
            text: capture.masked.text,
            objects,
            dictionary: input.dictionary,
          },
        },
        { signal: abort.signal },
      );
      if (current(key) !== run) return;
      if (reply._tag === "Failure") return fail(key, run, atomCommandFailureMessage(reply, m));
      if (!isSafeCleanup(capture, reply.value))
        return fail(
          key,
          run,
          m(msg("The model changed something it has to keep, such as code or a file.")),
        );
      write(key, {
        projectId,
        phase: "ready",
        before,
        edit: editMobileDraft(capture, reply.value),
        changes: [],
      });
      return;
    }
    if (!projectId || !modelSelection) return;
    const ref = refine?.ref ?? { environmentId, threadId: ThreadId.make(uuid()) };
    const helper: Helper = {
      ref,
      projectId,
      runtimeMode,
      forDraft: !input.hasThread,
      messageId: MessageId.make(uuid()),
      mark: uuid().slice(0, 8),
    };
    const run: Run = { projectId, phase: "helper", capture, helper };
    watch(key, input);
    write(key, run);
    if (!refine) {
      const title = "Help me write";
      const created = input.hasThread
        ? await runAtomCommand(registry, commands.forkSideChat, {
            environmentId,
            input: {
              sourceThreadId: threadId,
              targetThreadId: ref.threadId,
              promptHelper: true,
              title,
            },
          })
        : await runAtomCommand(registry, commands.create, {
            environmentId,
            input: {
              threadId: ref.threadId,
              projectId,
              title,
              modelSelection,
              runtimeMode,
              interactionMode: "default",
              branch: input.branch ?? null,
              worktreePath: input.worktreePath ?? null,
              promptHelperFor: threadId,
            },
          });
      if (created._tag === "Failure") return fail(key, run, atomCommandFailureMessage(created, m));
      if (current(key) !== run) return discard(helper);
    }
    await send(
      key,
      run,
      buildPromptHelperMessage({
        instructions: settings?.promptWritingInstructions ?? "",
        text: capture.masked.text,
        objects,
        attachmentCount: before.attachmentIds.length,
        refining: !!refine,
        mark: helper.mark,
      }),
      m,
    );
  }
  function settle(input: MobileAssistInput, m: Resolve) {
    const key = threadKey(input.ref);
    const run = current(key);
    if (!run) return;
    if (run.projectId !== input.projectId) return stop(input.ref);
    if (run.phase === "helper") {
      const status = registry.get(progress(key));
      if (!status || status.run !== run || status.question) return;
      const failure = m(msg("The helper finished without writing a message."));
      if (status.reply.state === "failed") return fail(key, run, status.reply.message ?? failure);
      if (status.reply.state === "stopped")
        return fail(key, run, m(msg("The helper was stopped before it finished.")));
      if (status.text === null) return;
      const parsed = readWrittenPrompt(status.text, run.helper.mark, run.capture.masked);
      if (!parsed) {
        if (run.helper.retried) return fail(key, run, failure);
        const retry = {
          ...run,
          helper: { ...run.helper, messageId: MessageId.make(uuid()), retried: true },
        };
        write(key, retry);
        void send(key, retry, promptHelperRetryMessage(run.helper.mark), m);
        return;
      }
      write(key, {
        projectId: run.projectId,
        phase: "ready",
        helper: run.helper,
        before: run.capture.draft.before,
        edit: editMobileDraft(run.capture, parsed.result),
        changes: parsed.changes,
      });
      return;
    }
    if (!input.available || input.busy()) return;
    if (run.phase === "ready" && unchanged(key, input.read(), run.before)) {
      input.replace(run.edit.after);
      write(key, { ...run, phase: "applied", edit: { ...run.edit, after: input.read() } });
    }
    if (
      run.phase === "applied" &&
      input.read().text.trim() === "" &&
      !input.read().pending?.length &&
      !sameDraft(input.read(), run.edit.after)
    )
      stop(input.ref);
  }
  function apply(
    input: MobileAssistInput,
    run: Run,
    action: "replace" | "undo" | "suggest" | "dismiss",
  ) {
    const key = threadKey(input.ref);
    if (current(key) !== run || run.projectId !== input.projectId) return;
    if (action === "dismiss") {
      if (run.phase === "applied" && run.helper) write(key, { ...run, dismissed: true });
      else stop(input.ref);
      return;
    }
    if (!input.available || input.busy()) return;
    const before = input.read();
    if (
      run.phase === "ready" &&
      action === "replace" &&
      run.helper &&
      sameContext(before, run.before)
    ) {
      input.replace(run.edit.after);
      write(key, { ...run, phase: "applied", before, edit: { ...run.edit, after: input.read() } });
    }
    if (run.phase !== "applied" || !sameDraft(before, run.edit.after)) return;
    if (action === "undo") {
      input.replace(run.before);
      stop(input.ref);
    }
    if (action === "suggest" && run.edit.suggestion) {
      input.replace(run.edit.suggestion.draft);
      write(key, {
        ...run,
        edit: { after: input.read(), note: null, suggestion: null },
      });
    }
  }
  function presentation(
    input: MobileAssistInput,
    run: Run | undefined,
    m: Resolve,
    copy: (text: string) => void,
    show: (title: string, message: string) => void,
  ) {
    const key = threadKey(input.ref);
    type Command = "composer.cleanUp" | "composer.helpMeWrite";
    const actions: Array<{ label: string; onPress: () => void; command?: Command }> = [];
    const lines: string[] = [];
    if (run && run.projectId !== input.projectId) return { actions, lines };
    const add = (label: string, onPress: () => void, command?: Command) =>
      actions.push({ label, onPress, ...(command ? { command } : {}) });
    const stopAction = () =>
      add(m(msg("Stop")), () => {
        if (current(key) === run) stop(input.ref);
      });
    if (run?.phase === "cleanup" || run?.phase === "helper") {
      lines.push(run.phase === "cleanup" ? m(msg("Cleaning up…")) : m(msg("Help me write")));
      stopAction();
      return { actions, lines };
    }
    if (!input.available || input.busy()) return { actions, lines };
    const dismiss = () => {
      if (run) apply(input, run, "dismiss");
    };
    const before = input.read();
    if (run?.phase === "failed") {
      lines.push(run.message);
      add(m(msg("Dismiss")), dismiss);
      return { actions, lines };
    }
    if (run?.phase === "ready") {
      if (!unchanged(key, before, run.before)) {
        lines.push(m(msg("You edited the draft in the meantime")));
        if (run.helper && sameContext(before, run.before))
          add(m(msg("Replace draft")), () => apply(input, run, "replace"));
        else add(m(msg("Copy result")), () => copy(run.edit.after.text));
        add(m(msg("Keep my draft")), dismiss);
      }
      return { actions, lines };
    }
    const { cleanup, helper } = options(input);
    const local = isLocalReport(before.text);
    if (run && !run.dismissed && sameDraft(before, run.edit.after)) {
      const { suggestion, note } = run.edit;
      if (note) lines.push(note);
      else lines.push(run.helper ? m(msg("Message written")) : m(msg("Draft cleaned up")));
      for (const { from, to, missing } of suggestion?.changes ?? run.changes) {
        lines.push(
          to === null
            ? m(msg`Leaves out ${{ from }}`)
            : missing
              ? m(msg`Changes a file mention: ${{ from }} → ${{ to }} (file not found)`)
              : m(msg`Changes a file mention: ${{ from }} → ${{ to }}`),
        );
      }
      if (suggestion) lines.push(suggestion.preview);
      if (note || lines.length > 1) {
        const fullText = lines.join("\n\n");
        add(m(msg("Show more")), () =>
          show(run.helper ? m(msg("Help me write")) : m(msg("Prompt cleanup")), fullText),
        );
        if (lines.length > 3) lines.splice(2, lines.length - 3);
      }
      if (!sameDraft(before, run.before)) add(m(msg("Undo")), () => apply(input, run, "undo"));
      if (suggestion) {
        add(m(msg("Apply suggestion")), () => apply(input, run, "suggest"));
      }
      add(m(msg("Dismiss")), dismiss);
    } else if (!local && cleanup && (before.text.trim() || before.pending?.length)) {
      add(m(msg("Clean up")), () => void start(input, "cleanup", m), "composer.cleanUp");
    }
    if (
      !local &&
      helper &&
      (!run || run.helper || run.dismissed || !sameDraft(before, run.edit.after))
    ) {
      add(
        run?.helper && before.text.trim() ? m(msg("Refine again")) : m(msg("Help me write")),
        () => void start(input, "helper", m),
        "composer.helpMeWrite",
      );
    }
    return { actions, lines };
  }
  return {
    presentation,
    run: (ref: ScopedThreadRef) => state(threadKey(ref)),
    progress: (ref: ScopedThreadRef) => progress(threadKey(ref)),
    start,
    sending,
    sent,
    onDraftDiscardDecision,
    stop,
    settle,
    apply,
    options,
  };
}

/** Both native menus list only models the selected machines have in common. */
export function promptCleanupModels(
  catalogs: ReadonlyArray<import("@t3tools/contracts/server").ServerConfig["providers"]>,
): ReadonlyArray<ModelSelection> {
  const [first, ...rest] = catalogs.map((providers) =>
    providers.filter((provider) => provider.supportsTextGeneration !== false),
  );
  return (
    first?.flatMap(({ instanceId, models }) =>
      models.flatMap(({ slug, supportsTextGeneration }) =>
        supportsTextGeneration !== false &&
        rest.every((providers) =>
          providers.some(
            (p) =>
              p.instanceId === instanceId &&
              p.models.some(
                (model) => model.slug === slug && model.supportsTextGeneration !== false,
              ),
          ),
        )
          ? [{ instanceId, model: slug }]
          : [],
      ),
    ) ?? []
  );
}

export function promptSettingsEditor(
  m: Resolve,
  ui: {
    readonly prompt: (
      title: string,
      value: string,
      help: string,
      accept: (text: string) => void,
    ) => void;
    readonly choose: (
      title: string,
      choices: ReadonlyArray<string>,
      accept: (index: number) => void,
    ) => void;
    readonly alert: (title: string, message: string) => void;
  },
) {
  const defaultModel = m(msg("Text generation model"));
  const modelName = (selection: ModelSelection | null) =>
    selection ? selection.instanceId + " · " + selection.model : defaultModel;
  const editModel = (
    models: ReadonlyArray<ModelSelection>,
    save: (model: ModelSelection | null) => void,
  ) => {
    const options = [null, ...models];
    ui.choose(m(msg("Clean up model")), options.map(modelName), (i) => save(options[i] ?? null));
  };
  const dictionary = m(msg("Personal dictionary"));
  const editWords = (words: SpeechCustomWords, save: (words: SpeechCustomWords) => void) => {
    const labels = words.map((word) => word.term);
    if (words.length < 100) labels.push(m(msg("Add word")));
    ui.choose(dictionary, labels, (index) => {
      const word = words[index];
      const finish = (term: string, aliases: string) => {
        const next = editDictionary(words, index, term, aliases);
        if (next) save(next);
        else
          ui.alert(
            dictionary,
            m(
              msg(
                "Use unique terms and aliases of up to 50 characters, with at most eight aliases per word.",
              ),
            ),
          );
      };
      ui.prompt(dictionary, word?.term ?? "", m(msg("Clear a word to remove it.")), (term) => {
        if (!term.trim()) return finish("", "");
        ui.prompt(
          m(msg("Aliases")),
          word?.aliases.join(", ") ?? "",
          m(msg("Separate alternate spellings with commas.")),
          (aliases) => finish(term, aliases),
        );
      });
    });
  };
  return { modelName, editModel, dictionary, editWords };
}
