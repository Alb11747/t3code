import { useAtomValue } from "@effect/atom-react";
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
  type RuleOption,
  type RuleProblem,
  ruleProblemText,
} from "@t3tools/client-runtime/state/compactionRules";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import {
  COMPACTION_LIMIT_NAMES,
  type CompactionLimitName,
  type CompactionRule,
  type CompactionRules,
  DEFAULT_COMPACTION_RULES,
} from "@t3tools/contracts/compactionLimits.fork";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { isManagedSettingPath } from "@t3tools/contracts/managedPolicy";
import { formatTokens } from "@t3tools/shared/usageFormat";
import { T, useGT, useLocale, useMessages } from "gt-react-native";
import { useState } from "react";
import { Pressable, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text, AppTextInput } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import * as Dialog from "../../components/ui/Dialog";
import { Menu } from "../../components/ui/Menu";
import { useProjects } from "../../state/entities";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { SettingsSection } from "./components/SettingsSection";
import type { SettingsTarget } from "./settings-environment-filter";

/** Fork: which threads get which compaction limits, one list per machine that supports rules. */
export function CompactionRulesSections(props: {
  readonly targets: ReadonlyArray<SettingsTarget>;
  readonly writable: ReadonlySet<EnvironmentId>;
}) {
  // An older server drops the setting without an error, so it is not offered there.
  return props.targets
    .filter((target) => target.serverConfig.environment.capabilities.compactionRules === true)
    .map((target) => (
      <EnvironmentRules
        key={target.environmentId}
        target={target}
        single={props.targets.length === 1}
        canWrite={props.writable.has(target.environmentId)}
      />
    ));
}

const ruleKey = (rule: CompactionRule) => JSON.stringify(rule.match);

function EnvironmentRules(props: {
  readonly target: SettingsTarget;
  readonly single: boolean;
  readonly canWrite: boolean;
}) {
  const gt = useGT();
  const m = useMessages();
  const locale = useLocale();
  const { environmentId, label, serverConfig } = props.target;
  const projects = useProjects();
  const providers = useAtomValue(serverEnvironment.providersValueAtom(environmentId));
  const updateSettings = useAtomCommand(serverEnvironment.updateSettings, { reportFailure: false });
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string>();
  // `null` adds a rule. The list can change meanwhile, so the edited one is found by its match.
  const [form, setForm] = useState<{ readonly rule: string | null } | null>(null);
  const rules = serverConfig.settings.compactionRules;
  // Someone else can remove the edited rule, which closes its form.
  const editing =
    form === null || form.rule === null || rules.some((rule) => ruleKey(rule) === form.rule)
      ? form
      : null;
  const names = compactionRuleNames(
    providers ?? [],
    projects.filter((project) => project.environmentId === environmentId),
  );
  const managed = isManagedSettingPath(serverConfig.managedPolicy, "compactionRules");
  const disabled = pending || managed || !props.canWrite;
  const isDefault = JSON.stringify(rules) === JSON.stringify(DEFAULT_COMPACTION_RULES);

  const openForm = (next: typeof form) => {
    setError(undefined);
    setForm(next);
  };
  const save = async (compactionRules: CompactionRules) => {
    setPending(true);
    setError(undefined);
    const result = await updateSettings({ environmentId, input: { patch: { compactionRules } } });
    setPending(false);
    if (result._tag !== "Failure") {
      setForm(null);
      return;
    }
    if (isAtomCommandInterrupted(result)) return;
    const cause = squashAtomCommandFailure(result);
    setError(cause instanceof Error ? cause.message : gt`Could not save settings`);
  };

  return (
    <SettingsSection
      separated
      problem={error}
      title={props.single ? gt`Compaction limits` : gt`Compaction limits · ${{ label }}`}
      footer={
        managed
          ? gt`Managed by ${{ organization: serverConfig.managedPolicy?.organization }}.`
          : gt`How large a thread's context may get, in tokens. For each limit, the rule that names a thread most closely wins. A limit set on the thread itself wins over every rule.`
      }
    >
      {rules.map((rule, index) => {
        const name = ruleMatchLabel(rule.match, names, m);
        return editing?.rule === ruleKey(rule) ? (
          <RuleForm
            key={`edit:${ruleKey(rule)}`}
            rule={rule}
            others={rules.filter((_, other) => other !== index)}
            names={names}
            disabled={disabled}
            onCancel={() => openForm(null)}
            onSave={(next) =>
              void save(rules.map((existing, other) => (other === index ? next : existing)))
            }
            onDelete={() => void save(rules.filter((_, other) => other !== index))}
          />
        ) : (
          <Pressable
            key={ruleKey(rule)}
            accessibilityRole="button"
            accessibilityLabel={gt`Edit the rule for ${{ label: name }}`}
            disabled={disabled || editing !== null}
            onPress={() => openForm({ rule: ruleKey(rule) })}
            className="min-h-14 flex-row items-center gap-3 px-4 py-3 active:opacity-60 disabled:opacity-50"
          >
            <View className="min-w-0 flex-1 gap-1">
              <Text textRole="body" className="text-foreground">
                {name}
              </Text>
              <Text textRole="footnote" className="text-foreground-muted">
                {ruleLimitsLabel(rule, (tokens) => formatTokens(tokens, locale), m)}
              </Text>
              {ruleCompactsDuringTurn(rule, rules, names.providers) ? <DuringTurnWarning /> : null}
            </View>
            <SymbolView name="chevron.right" size={16} tintColorClassName="accent-chevron" />
          </Pressable>
        );
      })}
      {rules.length === 0 ? (
        <Text textRole="footnote" className="px-4 py-3 text-foreground-muted">
          <T>
            No rules. Agents still get a reminder, and Claude Code and Codex compact at their own
            limits.
          </T>
        </Text>
      ) : null}
      {editing?.rule === null ? (
        <RuleForm
          key="add"
          rule={null}
          others={rules}
          names={names}
          disabled={disabled}
          onCancel={() => openForm(null)}
          onSave={(rule) => void save([...rules, rule])}
        />
      ) : (
        <View className="flex-row flex-wrap gap-2 px-4 py-3">
          <Button
            label={gt`Add rule`}
            icon="plus"
            size="compact"
            disabled={disabled || editing !== null}
            onPress={() => openForm({ rule: null })}
          />
          {isDefault ? null : (
            <Button
              label={gt`Reset to defaults`}
              tone="text"
              size="compact"
              disabled={disabled || editing !== null}
              onPress={() =>
                void Dialog.confirm({
                  title: gt`Reset compaction rules to default`,
                  message: gt`This replaces every rule here with the default ones.`,
                  confirmText: gt`Reset`,
                  destructive: true,
                  onConfirm: () => void save(DEFAULT_COMPACTION_RULES),
                })
              }
            />
          )}
        </View>
      )}
    </SettingsSection>
  );
}

function DuringTurnWarning() {
  return (
    <Text textRole="footnote" className="text-warning-foreground">
      <T>
        The provider limit is reached before auto-compact, so these threads can compact in the
        middle of a turn.
      </T>
    </Text>
  );
}

function ChoiceMenuRow(props: {
  readonly label: string;
  readonly value: string;
  readonly options: ReadonlyArray<RuleOption>;
  readonly onChoose: (value: string) => void;
}) {
  const gt = useGT();
  const selected = props.options.find((option) => option.value === props.value)?.label ?? "";
  return (
    <Menu
      actions={props.options.map((option) => ({
        id: option.value,
        title: option.label,
        state: option.value === props.value ? "on" : "off",
      }))}
      onPressAction={({ nativeEvent }) => props.onChoose(nativeEvent.event)}
    >
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={gt`${{ label: props.label }}, ${{ value: selected }}`}
        className="min-h-11 flex-row items-center gap-3 active:opacity-70"
      >
        <Text textRole="body" className="text-foreground">
          {props.label}
        </Text>
        <Text className="min-w-0 flex-1 text-right text-foreground-muted" numberOfLines={1}>
          {selected}
        </Text>
        <SymbolView name="chevron.down" size={14} tintColorClassName="accent-chevron" />
      </Pressable>
    </Menu>
  );
}

function RuleForm(props: {
  readonly rule: CompactionRule | null;
  readonly others: CompactionRules;
  readonly names: RuleNames;
  readonly disabled: boolean;
  readonly onSave: (rule: CompactionRule) => void;
  readonly onCancel: () => void;
  readonly onDelete?: () => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const { others, names } = props;
  const [draft, setDraft] = useState<RuleDraft>(() =>
    draftOfRule(props.rule ?? { match: {}, limits: {} }),
  );
  const [problem, setProblem] = useState<RuleProblem | null>(null);
  const result = ruleFromDraft(draft, others);
  const change = (next: Partial<RuleDraft>) => {
    setProblem(null);
    setDraft((current) => ({ ...current, ...next }));
  };
  const setLimit = (name: CompactionLimitName, limit: Partial<LimitDraft>) =>
    change({ limits: { ...draft.limits, [name]: { ...draft.limits[name], ...limit } } });

  return (
    <View className="gap-2 px-4 py-3">
      <Text textRole="footnote" className="text-foreground-muted">
        <T>The rule covers threads that match everything you choose here.</T>
      </Text>
      {ruleMatchFields(draft.match, names, m).map((field) => (
        <ChoiceMenuRow
          key={field.key}
          label={field.label}
          value={field.value}
          options={field.options}
          onChoose={(value) => change({ match: field.choose(value) })}
        />
      ))}
      {COMPACTION_LIMIT_NAMES.map((name) => {
        const limit = draft.limits[name];
        const label = m(COMPACTION_LIMIT_LABELS[name]);
        const modes = limitModeOptions(name, m);
        return (
          <View key={name} className="gap-1">
            <ChoiceMenuRow
              label={label}
              value={limit.mode}
              options={modes}
              onChoose={(value) => {
                const mode = modes.find((option) => option.value === value)?.value;
                if (mode !== undefined) setLimit(name, { mode });
              }}
            />
            {limit.mode === "tokens" ? (
              <AppTextInput
                accessibilityLabel={gt`${{ label }} in tokens`}
                defaultValue={limit.tokens}
                placeholder={gt`Tokens, such as 300000`}
                keyboardType="number-pad"
                onChangeText={(tokens) => setLimit(name, { tokens })}
                className="min-h-10 rounded-xl px-3 py-2 text-base text-foreground"
              />
            ) : null}
            <Text textRole="footnote" className="text-foreground-muted">
              {m(COMPACTION_LIMIT_HELP[name])}
            </Text>
          </View>
        );
      })}
      {"rule" in result &&
      ruleCompactsDuringTurn(result.rule, [...others, result.rule], names.providers) ? (
        <DuringTurnWarning />
      ) : null}
      {problem === null ? null : (
        <Text accessibilityRole="alert" textRole="footnote" className="text-danger-foreground">
          {ruleProblemText(problem, m)}
        </Text>
      )}
      <View className="flex-row flex-wrap gap-2 pt-1">
        <Button
          label={gt`Save`}
          tone="primary"
          size="compact"
          disabled={props.disabled}
          onPress={() => ("rule" in result ? props.onSave(result.rule) : setProblem(result))}
        />
        <Button label={gt`Cancel`} size="compact" onPress={props.onCancel} />
        {props.onDelete === undefined ? null : (
          <Button
            label={gt`Delete`}
            tone="danger"
            size="compact"
            disabled={props.disabled}
            onPress={props.onDelete}
          />
        )}
      </View>
    </View>
  );
}
