import {
  type CompactionLimitName,
  type CompactionRule,
  type CompactionRules,
  COMPACTION_LIMIT_NAMES,
  DEFAULT_COMPACTION_RULES,
} from "@t3tools/contracts/compactionLimits.fork";
import { PencilIcon, PlusIcon, Trash2Icon, TriangleAlertIcon } from "lucide-react";
import { T, useGT, useMessages } from "gt-react";
import { useId, useState } from "react";

import { useFormattingLocale } from "~/i18n/I18nProvider";
import { formatContextWindowTokens } from "~/lib/contextWindow";
import {
  COMPACTION_LIMIT_HELP,
  COMPACTION_LIMIT_LABELS,
  compactionRuleNames,
  draftOfRule,
  type LimitDraft,
  limitModeOptions,
  ruleCompactsDuringTurn,
  type RuleDraft,
  ruleFromDraft,
  ruleLimitsLabel,
  ruleMatchFields,
  ruleMatchLabel,
  type RuleNames,
  type RuleProblem,
  ruleProblemText,
} from "@t3tools/client-runtime/state/compactionRules";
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
import { useOptionalSettingsScope, useSettingsScope } from "./SettingsScopeContext";
import { SettingResetButton, SettingsRow } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";
import {
  useScopedSettings,
  useScopedSettingsMixed,
  useScopedSettingsWriteAllowed,
  useUpdateScopedSettings,
} from "./useScopedSettings";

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
  const environmentId = target?.environmentId ?? null;
  const environmentProviders = useEnvironmentProviders();
  const names = compactionRuleNames(
    environmentId === null ? [] : (environmentProviders.get(environmentId) ?? []),
    useProjects().filter((project) => project.environmentId === environmentId),
  );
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
              const label = ruleMatchLabel(rule.match, names, m);
              return (
                <li key={JSON.stringify(rule.match)} className="flex items-center gap-3 py-2">
                  <div className="min-w-0 flex-1">
                    <p className="truncate text-sm">{label}</p>
                    <p className="text-xs text-muted-foreground">
                      {ruleLimitsLabel(
                        rule,
                        (tokens) => formatContextWindowTokens(tokens, locale),
                        m,
                      )}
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

export function CompactionRuleForm({
  rule,
  others,
  names,
  onSave,
}: {
  readonly rule: CompactionRule | null;
  readonly others: CompactionRules;
  readonly names: RuleNames;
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
  const setLimit = (name: CompactionLimitName, limit: LimitDraft) => {
    setProblem(null);
    setDraft((current) => ({ ...current, limits: { ...current.limits, [name]: limit } }));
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
            {ruleMatchFields(draft.match, names, m).map((field) => (
              <div key={field.key} className="grid gap-1.5">
                <Label htmlFor={`${formId}-${field.key}`}>{field.label}</Label>
                <Select
                  value={field.value}
                  onValueChange={(value) => {
                    if (value === null) return;
                    setProblem(null);
                    setDraft({ ...draft, match: field.choose(value) });
                  }}
                >
                  <SelectTrigger id={`${formId}-${field.key}`} size="sm">
                    <SelectValue>
                      {(value: string) =>
                        field.options.find((option) => option.value === value)?.label ?? value
                      }
                    </SelectValue>
                  </SelectTrigger>
                  <SelectPopup>
                    {field.options.map(({ value, label }) => (
                      <SelectItem key={value} value={value}>
                        {label}
                      </SelectItem>
                    ))}
                  </SelectPopup>
                </Select>
              </div>
            ))}
          </div>
          <div className="grid gap-3">
            {COMPACTION_LIMIT_NAMES.map((name) => {
              const limit = draft.limits[name];
              const label = m(COMPACTION_LIMIT_LABELS[name]);
              const modes = limitModeOptions(name, m);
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
                            modes.find(({ value }) => value === mode)?.label ?? mode
                          }
                        </SelectValue>
                      </SelectTrigger>
                      <SelectPopup>
                        {modes.map(({ value, label }) => (
                          <SelectItem key={value} value={value}>
                            {label}
                          </SelectItem>
                        ))}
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
                  <p className="text-xs text-muted-foreground">{m(COMPACTION_LIMIT_HELP[name])}</p>
                </div>
              );
            })}
          </div>
          {"rule" in result &&
          ruleCompactsDuringTurn(result.rule, [...others, result.rule], names.providers) ? (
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
              {ruleProblemText(problem, m)}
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
