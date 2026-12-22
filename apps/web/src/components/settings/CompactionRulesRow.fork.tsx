import {
  type CompactionLimit,
  type CompactionLimitName,
  type CompactionRule,
  type CompactionRuleMatch,
  type CompactionRules,
  COMPACTION_LIMIT_NAMES,
  DEFAULT_COMPACTION_RULES,
  type EnvironmentId,
  MIN_COMPACTION_RULE_TOKENS,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
  type ThreadType,
} from "@t3tools/contracts";
import { PencilIcon, PlusIcon, Trash2Icon, TriangleAlertIcon } from "lucide-react";
import { msg, T, useGT, useMessages } from "gt-react";
import { useId, useState } from "react";

import type { MessageResolver } from "~/i18n/messages";
import { useFormattingLocale } from "~/i18n/I18nProvider";
import { formatContextWindowTokens } from "~/lib/contextWindow";
import { resolveProviderInstanceDisplayName } from "@t3tools/client-runtime/state/provider-instance-display";
import { useProjects } from "~/state/entities";
import { useEnvironmentProviders } from "~/state/environments";
import { Alert, AlertDescription } from "../ui/alert";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogClose,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { Input } from "../ui/input";
import { Label } from "../ui/label";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import {
  draftOfRule,
  type LimitDraft,
  ruleCompactsDuringTurn,
  type RuleDraft,
  ruleFromDraft,
  type RuleProblem,
} from "./compactionRules.fork";
import { useOptionalSettingsScope, useSettingsScope } from "./SettingsScopeContext";
import { SettingResetButton, SettingsRow } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";
import {
  useScopedSettings,
  useScopedSettingsMixed,
  useScopedSettingsWriteAllowed,
  useUpdateScopedSettings,
} from "./useScopedSettings";

const ANY = "any";
const THREAD_TYPE_LABELS: Readonly<Record<ThreadType, string>> = {
  coordinator: msg("Coordinators"),
  owner: msg("Long-running owners"),
  scheduled: msg("Scheduled threads"),
  subagent: msg("Subagents"),
  regular: msg("Other threads"),
};
const LIMIT_LABELS: Readonly<Record<CompactionLimitName, string>> = {
  reminder: msg("Reminder"),
  autoCompact: msg("Auto-compact"),
  provider: msg("Provider limit"),
};
const LIMIT_HELP: Readonly<Record<CompactionLimitName, string>> = {
  reminder: msg("Tells the agent its context is large. Compacts nothing."),
  autoCompact: msg("Compacts once the agent has ended its turn."),
  provider: msg("Claude Code or Codex compacts by itself, even during a turn."),
};
const DRIVERS = [
  { driver: ProviderDriverKind.make("claudeAgent"), label: "Claude" },
  { driver: ProviderDriverKind.make("codex"), label: "Codex" },
];
const isLimitedDriver = (driver: string) => DRIVERS.some((entry) => entry.driver === driver);

interface Option {
  readonly value: string;
  readonly label: string;
}

function problemText(problem: RuleProblem, m: MessageResolver): string {
  switch (problem.problem) {
    case "empty":
      return m(msg("Set at least one limit."));
    case "duplicate":
      return m(msg("Another rule already covers exactly these threads. Edit that one."));
    case "tokens":
      return m(msg`${{ limit: m(LIMIT_LABELS[problem.limit]) }}: enter a whole number of tokens.`);
    case "minimum":
      return m(
        msg`${{ limit: m(LIMIT_LABELS[problem.limit]) }}: use at least ${{ tokens: MIN_COMPACTION_RULE_TOKENS.toLocaleString() }} tokens.`,
      );
  }
}

/** Names what each part of a rule matches, with the raw ID where this client knows no name. */
function useRuleNames(environmentId: EnvironmentId | null) {
  const m = useMessages();
  const environmentProviders = useEnvironmentProviders();
  const allProjects = useProjects();
  const providers = (
    environmentId === null ? [] : (environmentProviders.get(environmentId) ?? [])
  ).filter((provider) => isLimitedDriver(provider.driver));
  const projects = allProjects
    .filter((project) => project.environmentId === environmentId)
    .map((project): Option => ({ value: project.id, label: project.title }));
  const nameOf = (options: ReadonlyArray<Option>, value: string) =>
    options.find((option) => option.value === value)?.label ?? value;
  const instances = providers.map((provider): Option => ({
    value: provider.instanceId,
    label: resolveProviderInstanceDisplayName(provider),
  }));
  const matchLabel = (match: CompactionRuleMatch) =>
    [
      match.threadType === undefined ? undefined : m(THREAD_TYPE_LABELS[match.threadType]),
      match.driver === undefined
        ? undefined
        : (DRIVERS.find((entry) => entry.driver === match.driver)?.label ?? match.driver),
      match.providerInstanceId === undefined
        ? undefined
        : nameOf(instances, match.providerInstanceId),
      match.model,
      match.projectId === undefined ? undefined : nameOf(projects, match.projectId),
    ]
      .filter((part) => part !== undefined)
      .join(" · ") || m(msg("All threads"));
  return { providers, projects, instances, matchLabel };
}

/** Fork: which threads get which compaction limits, edited as one list per machine. */
export function CompactionRulesRow() {
  // The provider panel can render without a settings scope, which leaves no machine to save for.
  return useOptionalSettingsScope() === null ? null : <ScopedCompactionRulesRow />;
}

function ScopedCompactionRulesRow() {
  const gt = useGT();
  const m = useMessages();
  const locale = useFormattingLocale();
  const setting = useSearchableSetting();
  const { scope, target, targets, connectedEnvironments } = useSettingsScope();
  const rules = useScopedSettings((settings) => settings.compactionRules);
  const mixed = useScopedSettingsMixed(["compactionRules"]);
  const canWrite = useScopedSettingsWriteAllowed();
  const updateSettings = useUpdateScopedSettings();
  const { matchLabel, ...names } = useRuleNames(target?.environmentId ?? null);
  // `null` adds a rule; an index edits that one.
  const [editing, setEditing] = useState<{ readonly index: number | null } | null>(null);

  // An older server drops the setting without an error, so it is not offered there.
  const supported = targets.every(
    ({ environmentId }) =>
      connectedEnvironments.find((environment) => environment.environmentId === environmentId)
        ?.serverConfig?.environment.capabilities.compactionRules === true,
  );
  if ((scope.kind !== "environment" && scope.kind !== "all") || targets.length === 0 || !supported)
    return null;

  const save = (compactionRules: CompactionRules) => updateSettings({ compactionRules });
  const isDefault = JSON.stringify(rules) === JSON.stringify(DEFAULT_COMPACTION_RULES);
  // Saving replaces the list, so editing one machine's would overwrite the others'.
  const readOnly = mixed || !canWrite;
  const limitText = (name: CompactionLimitName, limit: CompactionLimit) =>
    limit === "off"
      ? gt`${{ limit: m(LIMIT_LABELS[name]) }} off`
      : `${m(LIMIT_LABELS[name])} ${formatContextWindowTokens(limit, locale)}`;

  return (
    <>
      <SettingsRow
        serverScoped
        settingKeys={["compactionRules"]}
        mixed={mixed}
        {...setting("compaction-rules")}
        description={
          mixed
            ? gt`These machines have different rules. Choose one machine to edit its rules.`
            : gt`How large a thread's context may get, in tokens. For each limit, the rule that names a thread most closely wins. A limit set on the thread itself wins over every rule.`
        }
        resetAction={
          isDefault || mixed ? null : (
            <SettingResetButton
              ariaLabel={gt`Reset compaction rules to default`}
              onClick={() => save(DEFAULT_COMPACTION_RULES)}
            />
          )
        }
        control={
          <Button
            size="sm"
            variant="outline"
            disabled={readOnly}
            onClick={() => setEditing({ index: null })}
          >
            <PlusIcon aria-hidden />
            <T>Add rule</T>
          </Button>
        }
      >
        {mixed ? null : (
          <ul className="mt-2 divide-y divide-border/50 border-t border-border/50">
            {rules.map((rule, index) => {
              const label = matchLabel(rule.match);
              return (
                <li key={JSON.stringify(rule.match)} className="flex items-center gap-3 py-2">
                  <div className="min-w-0 flex-1">
                    <p className="truncate text-sm">{label}</p>
                    <p className="text-xs text-muted-foreground">
                      {COMPACTION_LIMIT_NAMES.flatMap((name) => {
                        const limit = rule.limits[name];
                        return limit === undefined ? [] : [limitText(name, limit)];
                      }).join(" · ")}
                    </p>
                    {ruleCompactsDuringTurn(rule, rules, names.providers) ? (
                      <p className="mt-1 flex items-start gap-1.5 text-xs text-warning-foreground">
                        <TriangleAlertIcon aria-hidden className="mt-0.5 size-3 shrink-0" />
                        <T>
                          The provider limit is reached before auto-compact, so these threads can
                          compact in the middle of a turn.
                        </T>
                      </p>
                    ) : null}
                  </div>
                  <Button
                    size="icon-sm"
                    variant="ghost-muted"
                    disabled={readOnly}
                    aria-label={gt`Edit the rule for ${{ label }}`}
                    onClick={() => setEditing({ index })}
                  >
                    <PencilIcon aria-hidden />
                  </Button>
                  <Button
                    size="icon-sm"
                    variant="ghost-destructive"
                    disabled={readOnly}
                    aria-label={gt`Delete the rule for ${{ label }}`}
                    onClick={() => save(rules.filter((_, other) => other !== index))}
                  >
                    <Trash2Icon aria-hidden />
                  </Button>
                </li>
              );
            })}
            {rules.length === 0 ? (
              <li className="py-2 text-xs text-muted-foreground">
                <T>
                  No rules. Agents still get a reminder, and Claude Code and Codex compact at their
                  own limits.
                </T>
              </li>
            ) : null}
          </ul>
        )}
      </SettingsRow>
      <Dialog open={editing !== null} onOpenChange={(open) => (open ? null : setEditing(null))}>
        <DialogPopup className="max-w-lg">
          {editing === null ? null : (
            <CompactionRuleForm
              rule={editing.index === null ? null : (rules[editing.index] ?? null)}
              others={rules.filter((_, index) => index !== editing.index)}
              names={names}
              onSave={(rule) => {
                save(
                  editing.index === null
                    ? [...rules, rule]
                    : rules.map((existing, index) => (index === editing.index ? rule : existing)),
                );
                setEditing(null);
              }}
            />
          )}
        </DialogPopup>
      </Dialog>
    </>
  );
}

function MatchSelect({
  id,
  label,
  anyLabel,
  value,
  options,
  onChange,
}: {
  readonly id: string;
  readonly label: string;
  readonly anyLabel: string;
  readonly value: string | undefined;
  readonly options: ReadonlyArray<Option>;
  readonly onChange: (value: string | undefined) => void;
}) {
  // A saved rule can name something this client no longer lists; keep it selectable.
  const listed =
    value === undefined || options.some((option) => option.value === value)
      ? options
      : [{ value, label: value }, ...options];
  const all = [{ value: ANY, label: anyLabel }, ...listed];
  return (
    <div className="grid gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      <Select
        value={value ?? ANY}
        onValueChange={(next) => onChange(next === ANY || next === null ? undefined : next)}
      >
        <SelectTrigger id={id} size="sm">
          <SelectValue>
            {(selected: string) =>
              all.find((option) => option.value === selected)?.label ?? selected
            }
          </SelectValue>
        </SelectTrigger>
        <SelectPopup>
          {all.map((option) => (
            <SelectItem key={option.value} value={option.value}>
              {option.label}
            </SelectItem>
          ))}
        </SelectPopup>
      </Select>
    </div>
  );
}

export function CompactionRuleForm({
  rule,
  others,
  names: { providers, instances, projects },
  onSave,
}: {
  readonly rule: CompactionRule | null;
  readonly others: CompactionRules;
  readonly names: {
    readonly providers: ReadonlyArray<ServerProvider>;
    readonly instances: ReadonlyArray<Option>;
    readonly projects: ReadonlyArray<Option>;
  };
  readonly onSave: (rule: CompactionRule) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const formId = useId();
  const [draft, setDraft] = useState<RuleDraft>(() =>
    draftOfRule(rule ?? { match: {}, limits: {} }),
  );
  const [problem, setProblem] = useState<RuleProblem | null>(null);
  const result = ruleFromDraft(draft, others);
  const { match } = draft;
  const provider =
    match.providerInstanceId === undefined ? match.driver : `instance:${match.providerInstanceId}`;
  const models = providers
    .filter(
      ({ driver, instanceId }) =>
        (match.driver === undefined || driver === match.driver) &&
        (match.providerInstanceId === undefined || instanceId === match.providerInstanceId),
    )
    .flatMap(({ models }) => models)
    .map(({ slug, name }): Option => ({ value: slug, label: name }))
    .filter(({ value }, index, all) => all.findIndex((other) => other.value === value) === index);
  const setMatch = (change: { readonly [Key in keyof CompactionRuleMatch]: unknown }) => {
    setProblem(null);
    setDraft((current) => ({
      ...current,
      match: Object.fromEntries(
        Object.entries({ ...current.match, ...change }).filter(([, value]) => value !== undefined),
      ) as CompactionRuleMatch,
    }));
  };
  const setLimit = (name: CompactionLimitName, limit: LimitDraft) => {
    setProblem(null);
    setDraft((current) => ({ ...current, limits: { ...current.limits, [name]: limit } }));
  };
  const modes = {
    unset: gt`From other rules`,
    off: gt({ context: "a limit that is turned off" })`Off`,
    tokens: gt`At`,
  };

  return (
    <>
      <DialogHeader>
        <DialogTitle>
          {rule === null ? gt`Add compaction rule` : gt`Edit compaction rule`}
        </DialogTitle>
        <DialogDescription>
          <T>The rule covers threads that match everything you choose here.</T>
        </DialogDescription>
      </DialogHeader>
      <DialogPanel>
        <form
          id={formId}
          className="grid gap-5"
          noValidate
          onSubmit={(event) => {
            event.preventDefault();
            if ("rule" in result) onSave(result.rule);
            else setProblem(result);
          }}
        >
          <div className="grid gap-3 sm:grid-cols-2">
            <MatchSelect
              id={`${formId}-threads`}
              label={gt`Threads`}
              anyLabel={gt`All threads`}
              value={match.threadType}
              options={Object.entries(THREAD_TYPE_LABELS).map(([value, label]) => ({
                value,
                label: m(label),
              }))}
              onChange={(threadType) => setMatch({ threadType })}
            />
            <MatchSelect
              id={`${formId}-provider`}
              label={gt`Provider`}
              anyLabel={gt`Claude and Codex`}
              value={provider}
              options={[
                ...DRIVERS.map(({ driver, label }) => ({ value: driver, label })),
                ...instances
                  .filter(({ value }) => !isLimitedDriver(value))
                  .map(({ value, label }) => ({ value: `instance:${value}`, label })),
              ]}
              onChange={(value) =>
                // The model list follows the provider, so a model from another one is dropped.
                setMatch(
                  value?.startsWith("instance:") === true
                    ? {
                        providerInstanceId: ProviderInstanceId.make(value.slice(9)),
                        driver: undefined,
                        model: undefined,
                      }
                    : {
                        driver: value === undefined ? undefined : ProviderDriverKind.make(value),
                        providerInstanceId: undefined,
                        model: undefined,
                      },
                )
              }
            />
            <MatchSelect
              id={`${formId}-model`}
              label={gt`Model`}
              anyLabel={gt`Any model`}
              value={match.model}
              options={models}
              onChange={(model) => setMatch({ model })}
            />
            <MatchSelect
              id={`${formId}-project`}
              label={gt`Project`}
              anyLabel={gt`Any project`}
              value={match.projectId}
              options={projects}
              onChange={(projectId) => setMatch({ projectId })}
            />
          </div>
          <div className="grid gap-3">
            {COMPACTION_LIMIT_NAMES.map((name) => {
              const limit = draft.limits[name];
              const label = m(LIMIT_LABELS[name]);
              return (
                <div key={name} className="grid gap-1.5">
                  <Label htmlFor={`${formId}-${name}-limit`}>{label}</Label>
                  <div className="flex items-center gap-2">
                    <Select
                      value={limit.mode}
                      onValueChange={(mode) =>
                        mode === null ? undefined : setLimit(name, { ...limit, mode })
                      }
                    >
                      <SelectTrigger id={`${formId}-${name}-limit`} size="sm">
                        <SelectValue>
                          {(mode: LimitDraft["mode"]) =>
                            mode === "off" && name === "provider"
                              ? gt`Provider's default`
                              : modes[mode]
                          }
                        </SelectValue>
                      </SelectTrigger>
                      <SelectPopup>
                        <SelectItem value="unset">{modes.unset}</SelectItem>
                        <SelectItem value="tokens">{modes.tokens}</SelectItem>
                        <SelectItem value="off">
                          {name === "provider" ? gt`Provider's default` : modes.off}
                        </SelectItem>
                      </SelectPopup>
                    </Select>
                    {limit.mode === "tokens" ? (
                      <Input
                        size="sm"
                        inputMode="numeric"
                        value={limit.tokens}
                        placeholder={gt`Tokens, such as 300000`}
                        aria-label={gt`${{ label }} in tokens`}
                        aria-invalid={
                          problem !== null && "limit" in problem && problem.limit === name
                        }
                        onChange={(event) =>
                          setLimit(name, { ...limit, tokens: event.target.value })
                        }
                      />
                    ) : null}
                  </div>
                  <p className="text-xs text-muted-foreground">{m(LIMIT_HELP[name])}</p>
                </div>
              );
            })}
          </div>
          {"rule" in result &&
          ruleCompactsDuringTurn(result.rule, [...others, result.rule], providers) ? (
            <Alert variant="warning">
              <TriangleAlertIcon />
              <AlertDescription>
                <T>
                  The provider limit is reached before auto-compact, so these threads can compact in
                  the middle of a turn.
                </T>
              </AlertDescription>
            </Alert>
          ) : null}
          {problem === null ? null : (
            <p role="alert" className="text-sm text-destructive">
              {problemText(problem, m)}
            </p>
          )}
        </form>
      </DialogPanel>
      <DialogFooter>
        <DialogClose render={<Button type="button" variant="outline" />}>
          <T>Cancel</T>
        </DialogClose>
        <Button type="submit" form={formId}>
          <T>Save</T>
        </Button>
      </DialogFooter>
    </>
  );
}
