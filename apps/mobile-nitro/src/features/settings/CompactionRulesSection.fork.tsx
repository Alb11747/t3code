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
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import { AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import {
  COMPACTION_LIMIT_NAMES,
  type CompactionLimitName,
  type CompactionRule,
  type CompactionRules,
  DEFAULT_COMPACTION_RULES,
} from "@t3tools/contracts/compactionLimits.fork";
import { isManagedSettingPath } from "@t3tools/contracts/managedPolicy";
import { formatTokens } from "@t3tools/shared/usageFormat";
import { msg } from "gt-i18n";
import { Text, View } from "nitro-ui-renderer";
import { useState } from "react";

import { m as mNow, useLocale, useMessages } from "../../i18n/messages.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { environmentProjects } from "../../state/threads.ts";
import { serverEnvironment, useEnvironmentScope } from "../../state/server.ts";
import { Button } from "../../ui/Button.tsx";
import { GroupedSection } from "../../ui/Grouped.tsx";
import { Icon } from "../../ui/Icon.tsx";
import { MenuOverlay } from "../../ui/MenuButton.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { useTheme } from "../../ui/theme.ts";
import { ConfirmRow, FieldRow } from "./controls.tsx";
import type { SettingsTarget } from "./EnvironmentPicker.tsx";

const DURING_TURN_WARNING = msg(
  "The provider limit is reached before auto-compact, so these threads can compact in the middle of a turn.",
);
const ROW_LAYOUT = {
  gap: 4,
  paddingLeft: 18,
  paddingRight: 18,
  paddingTop: 10,
  paddingBottom: 10,
} as const;

/** apps/mobile's compaction rules: one list per machine that supports them. */
export function CompactionRulesSections(props: {
  readonly targets: ReadonlyArray<SettingsTarget>;
}) {
  // An older server drops the setting without an error, so it is not offered there.
  return props.targets
    .filter((target) => target.serverConfig.environment.capabilities.compactionRules === true)
    .map((target) => (
      <EnvironmentRules
        key={target.environmentId}
        target={target}
        single={props.targets.length === 1}
      />
    ));
}

const ruleKey = (rule: CompactionRule) => JSON.stringify(rule.match);

function EnvironmentRules(props: { readonly target: SettingsTarget; readonly single: boolean }) {
  const m = useMessages();
  const locale = useLocale();
  const theme = useTheme();
  const { environmentId, label, serverConfig } = props.target;
  const projects = useAtomValue(environmentProjects.projectsAtom);
  const providers = useAtomValue(serverEnvironment.providersValueAtom(environmentId));
  const canWrite = useEnvironmentScope(environmentId, AuthSettingsWriteScope);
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
  const disabled = pending || managed || !canWrite;
  const isDefault = JSON.stringify(rules) === JSON.stringify(DEFAULT_COMPACTION_RULES);

  const openForm = (next: typeof form) => {
    setError(undefined);
    setForm(next);
  };
  const save = async (compactionRules: CompactionRules) => {
    setPending(true);
    setError(undefined);
    const result = await runAtomCommand(
      appAtomRegistry,
      serverEnvironment.updateSettings,
      { environmentId, input: { patch: { compactionRules } } },
      { reportFailure: false },
    );
    setPending(false);
    if (result._tag !== "Failure") {
      setForm(null);
      return;
    }
    if (isAtomCommandInterrupted(result)) return;
    const cause = squashAtomCommandFailure(result);
    setError(cause instanceof Error ? cause.message : mNow(msg("Could not save settings")));
  };

  return (
    <GroupedSection
      separated
      title={props.single ? m(msg("Compaction limits")) : m(msg`Compaction limits · ${{ label }}`)}
      problem={error}
      footer={
        managed
          ? m(msg`Managed by ${{ organization: serverConfig.managedPolicy?.organization }}.`)
          : m(
              msg(
                "How large a thread's context may get, in tokens. For each limit, the rule that names a thread most closely wins. A limit set on the thread itself wins over every rule.",
              ),
            )
      }
    >
      {rules.map((rule, index) =>
        editing?.rule === ruleKey(rule) ? (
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
            disabled={disabled || editing !== null}
            onPress={() => openForm({ rule: ruleKey(rule) })}
            layout={{ flexDirection: "row", alignItems: "center", paddingRight: 18 }}
          >
            <View layout={{ ...ROW_LAYOUT, flex: 1 }}>
              <Text
                fontSize={17}
                color={disabled ? theme.tertiary : theme.foreground}
                numberOfLines={0}
              >
                {ruleMatchLabel(rule.match, names, m)}
              </Text>
              <Text fontSize={14} color={theme.muted} numberOfLines={0}>
                {ruleLimitsLabel(rule, (tokens) => formatTokens(tokens, locale), m)}
              </Text>
              {ruleCompactsDuringTurn(rule, rules, names.providers) ? (
                <Text fontSize={14} color={theme.warningForeground} numberOfLines={0}>
                  {m(DURING_TURN_WARNING)}
                </Text>
              ) : null}
            </View>
            <Icon name="chevron.right" size={16} color={theme.chevron} />
          </Pressable>
        ),
      )}
      {rules.length === 0 ? (
        <View key="empty" layout={ROW_LAYOUT}>
          <Text fontSize={14} color={theme.muted} numberOfLines={0}>
            {m(
              msg(
                "No rules. Agents still get a reminder, and Claude Code and Codex compact at their own limits.",
              ),
            )}
          </Text>
        </View>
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
        <View key="add" layout={ROW_LAYOUT}>
          <Button
            label={m(msg("Add rule"))}
            icon="plus"
            compact
            disabled={disabled || editing !== null}
            onPress={() => openForm({ rule: null })}
          />
        </View>
      )}
      {isDefault ? null : (
        <ConfirmRow
          key="reset"
          icon="arrow.uturn.backward"
          title={m(msg("Reset to defaults"))}
          confirmTitle={m(msg("This replaces every rule here with the default ones."))}
          destructive
          disabled={disabled || editing !== null}
          onConfirm={() => void save(DEFAULT_COMPACTION_RULES)}
        />
      )}
    </GroupedSection>
  );
}

function ChoiceMenuRow(props: {
  readonly label: string;
  readonly value: string;
  readonly options: ReadonlyArray<RuleOption>;
  readonly onChoose: (value: string) => void;
}) {
  const theme = useTheme();
  return (
    <View
      layout={{
        flexDirection: "row",
        alignItems: "center",
        gap: 14,
        minHeight: 48,
        paddingLeft: 18,
        paddingRight: 18,
      }}
    >
      <Text fontSize={17} color={theme.foreground}>
        {props.label}
      </Text>
      <View layout={{ flexGrow: 1 }} />
      <Text
        fontSize={15}
        color={theme.muted}
        numberOfLines={1}
        ellipsizeMode="tail"
        layout={{ flexShrink: 1 }}
      >
        {props.options.find((option) => option.value === props.value)?.label ?? ""}
      </Text>
      <Icon name="chevron.up.chevron.down" size={12} color={theme.chevron} />
      <MenuOverlay
        accessibilityTitle={props.label}
        items={props.options.map((option) => ({
          id: option.value,
          title: option.label,
          group: "",
          on: option.value === props.value,
        }))}
        onSelect={props.onChoose}
      />
    </View>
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
  const m = useMessages();
  const theme = useTheme();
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
    <View layout={{ paddingTop: 6, paddingBottom: 6 }}>
      <View layout={ROW_LAYOUT}>
        <Text fontSize={14} color={theme.muted} numberOfLines={0}>
          {m(msg("The rule covers threads that match everything you choose here."))}
        </Text>
      </View>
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
        const modes = limitModeOptions(name, m);
        return (
          <View key={name}>
            <ChoiceMenuRow
              label={m(COMPACTION_LIMIT_LABELS[name])}
              value={limit.mode}
              options={modes}
              onChoose={(value) => {
                const mode = modes.find((option) => option.value === value)?.value;
                if (mode !== undefined) setLimit(name, { mode });
              }}
            />
            {limit.mode === "tokens" ? (
              <FieldRow
                defaultValue={limit.tokens}
                placeholder={m(msg("Tokens, such as 300000"))}
                verbatim
                onChange={(tokens) => setLimit(name, { tokens })}
              />
            ) : null}
            <View layout={{ paddingLeft: 18, paddingRight: 18, paddingBottom: 6 }}>
              <Text fontSize={14} color={theme.muted} numberOfLines={0}>
                {m(COMPACTION_LIMIT_HELP[name])}
              </Text>
            </View>
          </View>
        );
      })}
      {"rule" in result &&
      ruleCompactsDuringTurn(result.rule, [...others, result.rule], names.providers) ? (
        <View layout={ROW_LAYOUT}>
          <Text fontSize={14} color={theme.warningForeground} numberOfLines={0}>
            {m(DURING_TURN_WARNING)}
          </Text>
        </View>
      ) : null}
      {problem === null ? null : (
        <View layout={ROW_LAYOUT}>
          <Text fontSize={14} color={theme.danger} numberOfLines={0}>
            {ruleProblemText(problem, m)}
          </Text>
        </View>
      )}
      <View layout={{ ...ROW_LAYOUT, flexDirection: "row", flexWrap: "wrap", gap: 8 }}>
        <Button
          label={m(msg("Save"))}
          tone="primary"
          compact
          disabled={props.disabled}
          onPress={() => ("rule" in result ? props.onSave(result.rule) : setProblem(result))}
        />
        <Button label={m(msg("Cancel"))} compact onPress={props.onCancel} />
        {props.onDelete === undefined ? null : (
          <Button
            label={m(msg("Delete"))}
            tone="danger"
            compact
            disabled={props.disabled}
            onPress={props.onDelete}
          />
        )}
      </View>
    </View>
  );
}
