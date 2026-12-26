/** Fork: asks the owner's hook file, through its own worker thread. See `agentWork.fork.ts`. */
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationV2ConversationMessage } from "@t3tools/contracts/orchestrationV2";
import { resolveProjectProviderInstanceEnabled } from "@t3tools/contracts/settings";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as MessageSearch from "../orchestration-v2/MessageSearch.fork.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import {
  resolveScriptModel,
  scriptUsageAccounts,
} from "../scheduledTasks/ScheduledTaskScript.fork.ts";
import * as ServerSettings from "../serverSettings.ts";
import { hubSourceOf } from "../usage/ThreadAccountService.fork.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import {
  AgentWorkHook,
  type AgentWorkQuestion,
  type AgentWorkVerdict,
  isPersonMessage,
} from "./agentWork.fork.ts";
import { makeHookWorker } from "./hookWorker.fork.ts";

const REASON_LIMIT_CHARS = 2_000;

/** The words in order, so a quote still matches across line breaks, capitals, punctuation and Markdown. */
const quotedWords = (text: string) =>
  ` ${text
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, " ")
    .trim()} `;

export const layer = Layer.effect(
  AgentWorkHook,
  Effect.gen(function* () {
    const settings = yield* ServerSettings.ServerSettingsService;
    const providers = yield* ProviderRegistry.ProviderRegistry;
    const sources = yield* UsageLimitSources.UsageLimitSources;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const messageSearch = yield* MessageSearch.MessageSearch;
    const fs = yield* FileSystem.FileSystem;
    const paths = yield* Path.Path;
    const worker = makeHookWorker();
    yield* Effect.addFinalizer(() => Effect.sync(worker.close));

    // Without secrets: one that cannot be read must not turn the hook off.
    const hookPath = settings.getSettingsWithoutSecrets.pipe(
      Effect.map((current) => current.agentWorkHook),
    );
    /** Changes with the file; null when there is no file to run. */
    const versionOf = (path: string) =>
      paths.isAbsolute(path)
        ? fs.stat(path).pipe(
            Effect.map((info) =>
              info.type === "File"
                ? `${path}:${Option.getOrUndefined(info.mtime)?.getTime()}:${info.size}`
                : null,
            ),
            Effect.orElseSucceed(() => null),
          )
        : Effect.succeed(null);

    const reported = new Set<string>();
    let reportedVersion: string | null = null;

    /** The person's message the agent quotes; `confirmed` is null when it may be elsewhere. */
    const findRequest = Effect.fnUntraced(function* (text: string, linked: boolean) {
      const quote = quotedWords(text);
      const { matches } = yield* messageSearch.search({
        query: quote.trim() || text,
        authors: ["user"],
        order: "newest",
        limit: 5,
        maxChars: 1,
      });
      for (const { threadId, messageId, createdAt } of matches) {
        const { messages } = yield* projections.getThreadRecords(threadId, ["messages"], {
          messageIds: [messageId],
        });
        if (
          messages.some(
            (message) => isPersonMessage(message) && quotedWords(message.text).includes(quote),
          )
        )
          return { text, confirmed: true, at: createdAt, threadId };
      }
      return { text, confirmed: linked ? null : false, at: null, threadId: null };
    });

    const describeWork = Effect.fnUntraced(function* (messages: AgentWorkQuestion["messages"]) {
      const stated = messages.find(({ agentWork }) => agentWork !== undefined);
      if (stated?.agentWork === undefined) return null;
      const { kind, importance, request } = stated.agentWork;
      return {
        kind,
        importance,
        request:
          request === undefined
            ? null
            : yield* findRequest(request, stated.linkedSender !== undefined),
      };
    });

    const describeSender = Effect.fnUntraced(function* (
      messages: ReadonlyArray<
        Pick<OrchestrationV2ConversationMessage, "senderThreadId" | "linkedSender">
      >,
    ) {
      for (const { linkedSender, senderThreadId } of messages) {
        if (linkedSender !== undefined) return linkedSender;
        if (senderThreadId === undefined) continue;
        const shell = yield* projections.getThreadShell(senderThreadId);
        return { threadId: senderThreadId, title: shell?.title ?? null };
      }
      return null;
    });

    const decide = Effect.fnUntraced(function* (question: AgentWorkQuestion, path: string) {
      const version = yield* versionOf(path);
      if (version !== reportedVersion) reported.clear();
      reportedVersion = version;
      if (version === null) return { problem: "There is no file at that absolute path." };

      const providerList = yield* providers.getProviders;
      const snapshots = yield* sources.current;
      const { instanceId, model, options } = question.modelSelection;
      const provider = providerList.find((candidate) => candidate.instanceId === instanceId);
      const hub = provider === undefined ? null : hubSourceOf(provider, snapshots);
      const reply = yield* worker.call(path, version, {
        now: DateTime.formatIso(yield* DateTime.now),
        trigger: question.trigger,
        thread: question.thread,
        requestedBy: yield* describeSender(question.messages),
        model: {
          instanceId,
          driver: provider?.driver ?? null,
          model,
          options: Object.fromEntries((options ?? []).map(({ id, value }) => [id, value])),
        },
        account: question.accountChoice?.account ?? null,
        accounts: scriptUsageAccounts(providerList, snapshots).filter((account) =>
          hub === null
            ? account.instanceId === instanceId
            : account.sourceId === hub.id && account.driver === provider?.driver,
        ),
        work: yield* describeWork(question.messages),
      });
      if ("problem" in reply) return reply;

      const { answer } = reply;
      if (answer === undefined || answer === null || answer === true) return {};
      const fields = (answer === false ? { allow: false } : answer) as Record<string, unknown>;
      if (typeof fields !== "object" || Array.isArray(fields))
        return { problem: "It must return true, false or an object." };
      if (fields.allow !== undefined && typeof fields.allow !== "boolean")
        return { problem: "`allow` must be true or false." };
      const reason =
        typeof fields.reason === "string" && fields.reason.trim() !== ""
          ? fields.reason.trim().slice(0, REASON_LIMIT_CHARS)
          : null;
      const refuse = (text: string) => ({
        refusal: `The user's work hook refused this on ${model}: ${text}`,
      });
      if (fields.allow === false) return refuse(reason ?? "It gave no reason.");
      if (fields.model === undefined || fields.model === null) return {};

      const current = yield* settings.getSettingsWithoutSecrets;
      const picked: ModelSelection | string = resolveScriptModel(fields.model, {
        current: question.modelSelection,
        providers: providerList,
        disabledForProject: providerList.flatMap((candidate) =>
          resolveProjectProviderInstanceEnabled(current, question.projectId, candidate.instanceId)
            ? []
            : [candidate.instanceId],
        ),
      });
      if (typeof picked === "string") return { problem: picked };
      const modes = providerList.find(
        (candidate) => candidate.instanceId === picked.instanceId,
      )?.supportedRuntimeModes;
      const replaceable =
        question.replaceableIn !== null &&
        (modes === undefined || modes.includes(question.replaceableIn));
      // Only an object can name other options for the same model.
      if (
        picked.instanceId === instanceId &&
        picked.model === model &&
        (!replaceable || typeof fields.model === "string")
      )
        return {};
      return replaceable
        ? { modelSelection: picked }
        : refuse(
            `${reason === null ? "" : `${reason} `}Use ${picked.model} on ${picked.instanceId} instead.`,
          );
    });

    return {
      // When the settings cannot be read, `ask` reports that.
      enabled: hookPath.pipe(
        Effect.map((path) => path !== ""),
        Effect.orElseSucceed(() => true),
      ),
      ask: Effect.fn("AgentWorkHook.ask")(function* (question) {
        const path = yield* hookPath.pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Could not read the work hook setting", { cause }).pipe(
              Effect.as(null),
            ),
          ),
        );
        if (path === null)
          return {
            problem:
              "T3 could not read whether a work hook is set up, so agents start work without asking one. The server log says why.",
          };
        // `enabled` may have failed to read the settings just before.
        if (path === "") return {};
        const verdict: AgentWorkVerdict = yield* decide(question, path).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning("Could not ask the work hook", { cause }).pipe(
                  Effect.as({ problem: "T3 could not ask it; the server log says why." }),
                ),
          ),
        );
        return verdict.problem === undefined
          ? verdict
          : {
              problem: `The work hook ${path} did not decide, so agents start work without it. ${verdict.problem}`,
            };
      }),
      firstReport: (problem) => {
        if (reported.has(problem)) return false;
        reported.add(problem);
        return true;
      },
    };
  }),
);
