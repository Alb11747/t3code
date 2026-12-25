import { T, Var, msg, useGT, useMessages } from "gt-react";
import type { MessageResolver } from "~/i18n/messages";
import { useAtomValue } from "@effect/atom-react";
import {
  SCHEDULED_TASK_SCRIPT_EXAMPLES,
  type ScheduledTaskScriptDraft,
} from "@t3tools/client-runtime/scheduled-task-script";
import type {
  EnvironmentId,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  MAX_SCHEDULED_TASK_SCRIPT_CHARS,
  type ScheduledTaskScript,
  type ScheduledTaskTestScriptResult,
} from "@t3tools/contracts/scheduledTaskScript.fork";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { BookOpenIcon, ChevronDownIcon, FlaskConicalIcon } from "lucide-react";
import { useState } from "react";

import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";

import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { Collapsible, CollapsiblePanel, CollapsibleTrigger } from "../ui/collapsible";
import { Label } from "../ui/label";
import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { Textarea } from "../ui/textarea";

const OUTCOME_LABELS: Partial<Record<string, Parameters<MessageResolver>[0]>> = {
  run: msg({ context: "verb, the scheduled task runs" })`Runs`,
  skip: msg("Skips"),
  error: msg("Failed"),
};
const SCRIPT_PLACEHOLDER = "return true;";

function outcomeLabel(outcome: string, resolve: MessageResolver) {
  const label = OUTCOME_LABELS[outcome];
  return label === undefined ? outcome : resolve(label);
}

function outcomeVariant(outcome: string) {
  if (outcome === "run") return "success";
  if (outcome === "skip") return "warning";
  return "error";
}

function prettyJson(text: string): string {
  try {
    return JSON.stringify(JSON.parse(text), null, 2);
  } catch {
    return text;
  }
}

function describeModel(selection: ModelSelection): string {
  const options = (selection.options ?? []).map((option) => `${option.id} ${option.value}`);
  return `${selection.model} on ${selection.instanceId}${options.length ? ` (${options.join(", ")})` : ""}`;
}

function CodeBlock({ label, text }: { readonly label: string; readonly text: string }) {
  return (
    <div className="space-y-1">
      <p className="text-2xs font-medium uppercase tracking-wide text-muted-foreground">{label}</p>
      <pre className="max-h-48 overflow-auto rounded-md border border-border/60 bg-muted/40 p-2 font-mono text-xs whitespace-pre-wrap break-words">
        {text}
      </pre>
    </div>
  );
}

/** Fork: the Advanced section of the scheduled-task editor, holding the task's check script. */
export function ScheduledTaskScriptSection({
  environmentId,
  taskId,
  script,
  draft,
  onChange,
  testTarget,
  resolveTestProjectId,
  disabled,
}: {
  readonly environmentId: EnvironmentId;
  readonly taskId: ScheduledTaskId | null;
  /** The saved script as the server last reported it. */
  readonly script: ScheduledTaskScript | undefined;
  readonly draft: ScheduledTaskScriptDraft;
  readonly onChange: (draft: ScheduledTaskScriptDraft) => void;
  readonly testTarget: {
    readonly prompt: string;
    readonly threadId: ThreadId | null;
    readonly modelSelection: ModelSelection | null;
  };
  readonly resolveTestProjectId:
    | ((onFailure: (error: unknown) => void) => Promise<ProjectId | undefined>)
    | undefined;
  readonly disabled: boolean;
}) {
  const gt = useGT();
  const messages = useMessages();
  const canEdit = useAtomValue(
    serverEnvironment.testScheduledTaskScript.permissionAtom(environmentId),
  );
  const testScript = useAtomCommand(serverEnvironment.testScheduledTaskScript, {
    label: "scheduled task test script",
  });
  const [testing, setTesting] = useState(false);
  const [result, setResult] = useState<ScheduledTaskTestScriptResult | null>(null);
  const [testError, setTestError] = useState<string | null>(null);
  const hasSource = draft.source.trim() !== "";
  const lastCheck = script?.lastCheck ?? null;

  const runTest = async () => {
    if (!hasSource || testing || resolveTestProjectId === undefined) return;
    setTesting(true);
    setTestError(null);
    const projectId = await resolveTestProjectId((error) => setTestError(String(error)));
    if (projectId === undefined) {
      setTesting(false);
      return;
    }
    const outcome = await testScript({
      environmentId,
      input: {
        source: draft.source,
        ...(taskId === null ? {} : { id: taskId }),
        prompt: testTarget.prompt,
        projectId,
        threadId: testTarget.threadId,
        ...(testTarget.modelSelection === null
          ? {}
          : { modelSelection: testTarget.modelSelection }),
      },
    });
    setTesting(false);
    if (outcome._tag === "Success") setResult(outcome.value);
    else if (!isAtomCommandInterrupted(outcome))
      setTestError(String(squashAtomCommandFailure(outcome)));
  };

  return (
    <div className="rounded-lg border border-border/70">
      <Collapsible defaultOpen={hasSource}>
        <CollapsibleTrigger className="group flex w-full items-center gap-2 px-3 py-2 text-left text-sm font-medium">
          <span className="flex-1">
            <T>Advanced</T>
          </span>
          {hasSource ? (
            <Badge variant="info" size="sm">
              <T>Script</T>
            </Badge>
          ) : null}
          <ChevronDownIcon className="size-4 text-muted-foreground transition-transform group-data-panel-open:rotate-180" />
        </CollapsibleTrigger>
        <CollapsiblePanel>
          <div className="space-y-3 border-t border-border/70 px-3 py-3">
            <div className="flex items-start justify-between gap-3">
              <div className="min-w-0 space-y-1">
                <Label htmlFor="scheduled-task-script">
                  <T>Check script</T>
                </Label>
                <p className="text-xs text-muted-foreground">
                  <T>
                    JavaScript that runs on the server before each run, including webhook runs.
                    Return{" "}
                    <Var>
                      <code>false</code>
                    </Var>{" "}
                    to skip, or{" "}
                    <Var>
                      <code>
                        {"{ run, prompt, model, nextRunAt, reason, compact, freshSession }"}
                      </code>
                    </Var>
                    .{" "}
                    <Var>
                      <code>model</code>
                    </Var>{" "}
                    picks this run&apos;s model from{" "}
                    <Var>
                      <code>ctx.providers</code>
                    </Var>
                    , and{" "}
                    <Var>
                      <code>compact</code>
                    </Var>{" "}
                    or{" "}
                    <Var>
                      <code>freshSession</code>
                    </Var>{" "}
                    compacts or resets the bound thread&apos;s conversation first.{" "}
                    <Var>
                      <code>ctx</code>
                    </Var>{" "}
                    also holds usage for every account, the bound thread (including its Claude cache
                    expiry), the webhook request, and{" "}
                    <Var>
                      <code>ctx.state</code>
                    </Var>
                    , which is saved when the run is skipped or its message is sent. If it throws,
                    the run fails.
                  </T>
                </p>
              </div>
              <Menu>
                <MenuTrigger
                  render={<Button size="sm" variant="outline" disabled={disabled || !canEdit} />}
                >
                  <BookOpenIcon />
                  <T>Examples</T>
                </MenuTrigger>
                <MenuPopup align="end">
                  {SCHEDULED_TASK_SCRIPT_EXAMPLES.map((example) => (
                    <MenuItem
                      key={example.id}
                      onClick={() => onChange({ ...draft, source: example.source })}
                    >
                      <div className="flex flex-col">
                        <span>{messages(example.label)}</span>
                        <span className="text-xs text-muted-foreground">
                          {messages(example.description)}
                        </span>
                      </div>
                    </MenuItem>
                  ))}
                </MenuPopup>
              </Menu>
            </div>
            <div className="font-mono">
              <Textarea
                id="scheduled-task-script"
                rows={8}
                spellCheck={false}
                placeholder={SCRIPT_PLACEHOLDER}
                maxLength={MAX_SCHEDULED_TASK_SCRIPT_CHARS}
                readOnly={!canEdit}
                disabled={disabled}
                value={draft.source}
                onChange={(event) => onChange({ ...draft, source: event.target.value })}
              />
            </div>
            {!canEdit ? (
              <p className="text-xs text-muted-foreground">
                <T>Editing or testing a script needs terminal access to this environment.</T>
              </p>
            ) : null}
            <div className="flex flex-wrap items-center gap-2">
              <Button
                size="sm"
                variant="outline"
                disabled={
                  disabled ||
                  !canEdit ||
                  !hasSource ||
                  testing ||
                  resolveTestProjectId === undefined
                }
                onClick={() => void runTest()}
              >
                <FlaskConicalIcon />
                {testing ? gt`Testing…` : gt`Test script`}
              </Button>
              <span className="text-xs text-muted-foreground">
                <T>Runs it now without starting a run or saving state.</T>
              </span>
            </div>
            {testError ? <p className="text-xs text-destructive-foreground">{testError}</p> : null}
            {result ? (
              <div className="space-y-2 rounded-md border border-border/60 p-2">
                <div className="flex flex-wrap items-center gap-2 text-xs">
                  <Badge variant={outcomeVariant(result.outcome)}>
                    {outcomeLabel(result.outcome, messages)}
                  </Badge>
                  <span className="text-muted-foreground">{result.durationMs} ms</span>
                  {result.decision?.reason ? <span>{result.decision.reason}</span> : null}
                </div>
                {result.error ? <CodeBlock label={gt`Error`} text={result.error} /> : null}
                {result.decision?.prompt ? (
                  <CodeBlock label={gt`Prompt`} text={result.decision.prompt} />
                ) : null}
                {result.decision?.modelSelection ? (
                  <p className="text-xs">
                    <T>
                      Runs on <Var>{describeModel(result.decision.modelSelection)}</Var>.
                    </T>
                  </p>
                ) : null}
                {result.decision?.run && result.decision.freshSession !== undefined ? (
                  <p className="text-xs">
                    {result.decision.freshSession ? (
                      <T>In its thread, starts a fresh session.</T>
                    ) : (
                      <T>In its thread, continues the conversation.</T>
                    )}
                  </p>
                ) : null}
                {result.decision?.run &&
                result.decision.compact &&
                result.decision.freshSession !== true ? (
                  <p className="text-xs">
                    <T>
                      In its thread, compacts a Claude or Codex conversation first, unless the run
                      starts a fresh session.
                    </T>
                  </p>
                ) : null}
                {result.decision?.nextRunAt ? (
                  <p className="text-xs">
                    <T>
                      Next run moves to{" "}
                      <Var>{new Date(result.decision.nextRunAt).toLocaleString()}</Var>.
                    </T>
                  </p>
                ) : null}
                {result.logs ? <CodeBlock label={gt`Logs`} text={result.logs} /> : null}
                {result.decision?.state ? (
                  <CodeBlock
                    label={gt`State it would save`}
                    text={prettyJson(result.decision.state)}
                  />
                ) : null}
                <details>
                  <summary className="cursor-pointer text-xs text-muted-foreground">ctx</summary>
                  <CodeBlock label={gt`Context`} text={prettyJson(result.context)} />
                </details>
              </div>
            ) : null}
            {lastCheck ? (
              <div className="space-y-1 text-xs">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="text-muted-foreground">
                    <T>Last check</T>
                  </span>
                  <Badge variant={outcomeVariant(lastCheck.outcome)} size="sm">
                    {outcomeLabel(lastCheck.outcome, messages)}
                  </Badge>
                  <span className="text-muted-foreground">
                    {new Date(lastCheck.at).toLocaleString()}
                  </span>
                </div>
                {lastCheck.message ? <p className="break-words">{lastCheck.message}</p> : null}
                {lastCheck.modelSelection ? (
                  <p>
                    <T>
                      Ran on <Var>{describeModel(lastCheck.modelSelection)}</Var>.
                    </T>
                  </p>
                ) : null}
                {lastCheck.logs ? <CodeBlock label={gt`Logs`} text={lastCheck.logs} /> : null}
              </div>
            ) : null}
            {script?.state ? (
              <div className="space-y-1.5">
                <CodeBlock label={gt`Saved state`} text={prettyJson(script.state)} />
                <Button
                  size="xs"
                  variant="outline"
                  disabled={disabled || !canEdit}
                  onClick={() => onChange({ ...draft, resetState: !draft.resetState })}
                >
                  {draft.resetState ? gt`Keep state` : gt`Reset state`}
                </Button>
                {draft.resetState ? (
                  <span className="ms-2 text-xs text-muted-foreground">
                    <T>State clears when you save.</T>
                  </span>
                ) : null}
              </div>
            ) : null}
          </div>
        </CollapsiblePanel>
      </Collapsible>
    </div>
  );
}
